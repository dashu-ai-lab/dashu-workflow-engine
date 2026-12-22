package workflowengine

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/infrastructure/postgres"
)

// StartDatabase 是持久写入需要的最小事务依赖，不负责连接管理和迁移。
type StartDatabase interface {
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

// PersistentStarter 装配在线授权和启动事务，不直接执行已受理的队列记录。
type PersistentStarter struct {
	store postgres.StartStore
	guard DispatchAuthority
}

// DispatchAuthority 启动用例只需派发许可，不需持有任何节点调用权限。
type DispatchAuthority = application.DispatchAuthority

// StartReceipt 是引擎原始受理事实，不包含之后运行进度、成果或凭据。
// Governance 操作 ID 与 OperationID 独立，调用方不能假定两者相同。
type StartReceipt = application.StartReceipt

// NewPersistentStarter 强制注入在线授权，不能以无依赖方式创建生产受理入口。
func NewPersistentStarter(db StartDatabase, guard DispatchAuthority) (*PersistentStarter, error) {
	if db == nil || guard == nil {
		return nil, ErrPermission
	}
	return &PersistentStarter{store: postgres.StartStore{DB: db}, guard: guard}, nil
}

// Start 在开事务前验权，包括原键重放。caller 必须由受信接入层提供，
// 不得是未经验证的请求字段。成功只表示运行、回执及首事件已经一同提交。
func (s *PersistentStarter) Start(ctx context.Context, caller, key string, d Dispatch) (StartReceipt, error) {
	return application.Start(ctx, caller, key, d, commandUUID, s.guard, s.store)
}

// validPersistentStart 的 UUID 限制只用于 HTTP v1 对应的持久路径，
// 不改变本地验证内核使用的短标识。数据库仍通过列类型执行最终校验。
func validPersistentStart(caller, key string, d Dispatch) bool {
	return application.ValidPersistentStart(caller, key, d, commandUUID)
}

// commandUUID 延用既有驱动的解析兼容性，应用层只接收成功标志和规范值。
func commandUUID(value string) (string, bool) {
	var id pgtype.UUID
	if id.Scan(value) != nil {
		return "", false
	}
	return id.String(), true
}
