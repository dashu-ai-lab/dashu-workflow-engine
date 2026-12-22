package postgres

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/domain"
)

// CheckpointObjects 是独立对象库的适配器，不接触运行事务、恢复决定或对外成果。
// 实例绑定一个已分配的租户和环境，不根据来访请求切换对象域。
// 密钥在构造时转换为只读密码实例，供调度器并发读取；不写入数据库。
type CheckpointObjects struct {
	store       CiphertextStore
	tenant      string
	environment string
	active      string
	keys        map[string]cipher.AEAD
}

// NewCheckpointObjects 接收活动写密钥及可读历史密钥。
// 拒绝缺失或无效配置，不从数据库、请求或日志获取密钥，也不允许明文回退。
func NewCheckpointObjects(
	db RowQuerier, tenant, environment, active string, keys map[string][]byte,
) (*CheckpointObjects, error) {
	if db == nil || !domain.IsRef(tenant) || !domain.IsRef(environment) || !domain.IsRef(active) ||
		len(keys) == 0 || len(keys) > 16 {
		return nil, application.ErrInput
	}
	objects := &CheckpointObjects{store: CiphertextStore{DB: db}, tenant: tenant,
		environment: environment, active: active, keys: make(map[string]cipher.AEAD)}
	for ref, key := range keys {
		if !domain.IsRef(ref) || len(key) != 32 {
			return nil, application.ErrInput
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, application.ErrInput
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return nil, application.ErrInput
		}
		objects.keys[ref] = gcm
	}
	if objects.keys[active] == nil {
		return nil, application.ErrInput
	}
	return objects, nil
}

// CheckReady 验证对象表与追加权限，不写探针记录，也不读变量正文。
// 探针不能证明密钥保管、历史对象完整性或跨域权威已就绪。
func (s *CheckpointObjects) CheckReady(ctx context.Context) error {
	canInsert, err := s.store.CheckReady(ctx)
	if err != nil || !canInsert {
		return application.ErrStoreUnavailable
	}
	return nil
}

// MatchesScope 供宿主在启动前核对队列与对象仓是否绑定同一作用域；不替代运行时授权。
func (s *CheckpointObjects) MatchesScope(tenant, environment string) bool {
	return s != nil && s.tenant == tenant && s.environment == environment
}

// coordinate 只允许精确 UUID 文本，避免不同拼写对应同库行却产生不同认证域。
// 引用不是访问凭证。调用者仍须通过运行元数据和当前治理授权检查。
func (s *CheckpointObjects) coordinate(run application.RunCoordinate, id string) bool {
	return run.Epoch > 0 && run.TenantID == s.tenant && run.EnvironmentRef == s.environment &&
		domain.IsRef(run.RunID) && canonicalCheckpointUUID(run.RunID) && canonicalCheckpointUUID(id)
}

// 对象仓使用的 UUID 文本规则由自身执行，不依赖 HTTP 路由的参数转换。
func canonicalCheckpointUUID(value string) bool {
	var id pgtype.UUID
	return len(value) == 36 && id.Scan(value) == nil && id.Valid && id.String() == value
}

// 引用是不透明内部位置，只有连同确切坐标一起传递才可用于对象查找。
func checkpointObjectRef(id string) string { return "checkpoint-" + id }

// 认证域绑定坐标、ID、引用和密钥版本。字段顺序与既有密文保持兼容。
// 保留结构化编码，禁止用未经约束的路径或分隔符拼接替换。
func checkpointAAD(run application.RunCoordinate, id, key string) []byte {
	encoded, _ := json.Marshal(struct {
		Domain string                    `json:"domain"`
		Run    application.RunCoordinate `json:"run"`
		ID     string                    `json:"id"`
		Ref    string                    `json:"ref"`
		Key    string                    `json:"key"`
	}{"kaiwu-workflow-checkpoint-object-v1", run, id, checkpointObjectRef(id), key})
	return encoded
}

// PutCheckpoint 校验作用域和正文后加密追加，绝不覆盖已有对象。
// 唯一键冲突后以新语句读回已提交对象，按原始字节判断重放，不改变原密钥版本。
func (s *CheckpointObjects) PutCheckpoint(
	ctx context.Context, run application.RunCoordinate, id string, raw json.RawMessage,
) (string, error) {
	if !s.coordinate(run, id) {
		return "", application.ErrPermission
	}
	if _, err := application.DecodeLocalCheckpoint(raw, run, id); err != nil {
		return "", err
	}
	gcm := s.keys[s.active]
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", application.ErrStoreUnavailable
	}
	sealed := gcm.Seal(nil, nonce, raw, checkpointAAD(run, id, s.active))
	saved, err := s.store.Insert(ctx, run, id, s.active, nonce, sealed)
	if err == nil {
		return checkpointObjectRef(saved), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		// 提交结果可能未知，此时不返回可被主库登记的未经确认引用。
		return "", application.ErrStoreUnavailable
	}
	prior, err := s.ReadCheckpoint(ctx, run, id, checkpointObjectRef(id))
	if err != nil || !bytes.Equal(prior, raw) {
		return "", application.ErrConflict
	}
	return checkpointObjectRef(id), nil
}

// ReadCheckpoint 不接受外部路径或 URL，只从原坐标读取原 ID。
// 标签与结构全部检查通过才返回正文，业务摘要交由运行侧独立验证。
func (s *CheckpointObjects) ReadCheckpoint(
	ctx context.Context, run application.RunCoordinate, id, ref string,
) (json.RawMessage, error) {
	if !s.coordinate(run, id) || ref != checkpointObjectRef(id) {
		return nil, application.ErrPermission
	}
	key, nonce, sealed, err := s.store.Read(ctx, run, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, application.ErrSnapshot
		}
		return nil, application.ErrStoreUnavailable
	}
	gcm := s.keys[key]
	if gcm == nil || len(nonce) != gcm.NonceSize() || len(sealed) > domain.MaxJSON+gcm.Overhead() {
		return nil, application.ErrSnapshot
	}
	raw, err := gcm.Open(nil, nonce, sealed, checkpointAAD(run, id, key))
	if err != nil {
		return nil, application.ErrSnapshot
	}
	if _, err := application.DecodeLocalCheckpoint(raw, run, id); err != nil {
		return nil, err
	}
	return raw, nil
}
