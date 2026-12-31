package workflowengine

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgtype"

	"dashu-ai/workflow-engine/internal/adapter/httpapi"
	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/infrastructure/postgres"
)

// WorkloadPrincipal 保留宿主提供工作负载身份的契约。
type WorkloadPrincipal = httpapi.WorkloadPrincipal

// HTTPAccess 保留对工作流对象的实时授权请求。
type HTTPAccess = httpapi.HTTPAccess

// HTTPVisibility 保留权限裁剪和游标视域契约。
type HTTPVisibility = httpapi.HTTPVisibility

// HTTPAuthority 是宿主注入的认证和授权权威，适配器不构造默认放行实现。
type HTTPAuthority = httpapi.HTTPAuthority

var (
	ErrAuthentication        = httpapi.ErrAuthentication
	ErrAuthenticationExpired = httpapi.ErrAuthenticationExpired
	ErrStoreUnavailable      = application.ErrStoreUnavailable
)

// httpBinding 由宿主持有；启动探针与 HTTP 就绪端点使用同一组装配结果。
type httpBinding struct {
	handler        http.Handler
	storageReady   func(context.Context) error
	authorityReady func(context.Context) error
}

// bindHTTP 把主库和各权威转成窄端口，入站适配器不能直接访问服务配置或数据库连接。
func bindHTTP(d ServiceDependencies, cp *PersistentCheckpoints, key []byte) (httpBinding, error) {
	start, err := NewPersistentStarter(d.DB, d.Dispatch)
	if err != nil {
		return httpBinding{}, err
	}
	cancel, err := NewPersistentCanceller(d.DB, d.Cancel)
	if err != nil {
		return httpBinding{}, err
	}
	resume, err := NewPersistentResumer(cp, d.Resume)
	if err != nil {
		return httpBinding{}, err
	}
	proof, err := NewPersistentNodeProofs(d.DB)
	if err != nil {
		return httpBinding{}, err
	}
	reader := postgres.RunReader{DB: d.DB}
	probe, _ := d.Checkpoints.(interface{ CheckReady(context.Context) error })
	ready := func(ctx context.Context) error {
		// 对象仓的独立追加权限不可由运行库探针代替。
		if err := reader.CheckSchema(ctx); err != nil {
			return err
		}
		if probe != nil {
			return probe.CheckReady(ctx)
		}
		return nil
	}
	a, err := httpapi.New(httpapi.Ports{
		Reader: reader, Auth: d.HTTPAuth, Start: start.Start, Cancel: cancel.Cancel,
		Resume: resume.Resume, Verify: proof.Verify, ValidStart: validPersistentStart,
		NormalizeResume: normalizeResumeRequest, ValidProof: validNodeProof, NormalizeUUID: uuidString,
		StorageReady: ready, AuthorityReady: d.Ready,
	}, key)
	if err != nil {
		return httpBinding{}, err
	}
	return httpBinding{handler: a.Routes(), storageReady: ready, authorityReady: d.Ready}, nil
}

// 保留旧 UUID 输入归一化，避免 HTTP 迁移改变客户端可提交的历史格式。
func uuidString(s string) string {
	var id pgtype.UUID
	if len(s) != 36 || id.Scan(s) != nil || !id.Valid {
		return ""
	}
	return id.String()
}
