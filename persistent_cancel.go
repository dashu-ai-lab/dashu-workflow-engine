package workflowengine

import (
	"context"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/infrastructure/postgres"
)

// CancelRequest 绑定原运行、期望纪元与治理取消决定，不能修改派发内容。
type CancelRequest = application.CancelRequest

// CancelGuard 核验调用者、作用域及决定确切绑定。原键重放也先验权。
type CancelGuard = application.CancelGuard

// CommandReceipt 是不可变的命令受理事实，不等于运行进入某个终态。
type CommandReceipt = application.CommandReceipt

// CancelReceipt 保留取消调用方的现有类型名。
type CancelReceipt = CommandReceipt

// PersistentCanceller 装配治理授权和取消事务，不把事务方法暴露给调用方。
type PersistentCanceller struct {
	store postgres.CancelStore
	guard CancelGuard
}

// NewPersistentCanceller 不允许省略当前治理决定的鉴权端口。
func NewPersistentCanceller(db StartDatabase, guard CancelGuard) (*PersistentCanceller, error) {
	if db == nil || guard == nil {
		return nil, ErrPermission
	}
	return &PersistentCanceller{store: postgres.CancelStore{DB: db}, guard: guard}, nil
}

// Cancel 始终先校验治理权威；事务中锁运行、保存原回执并写事件，外部服务不进事务。
// 已持久化的同键请求优先返回原回执，即使之后进入了另一状态；新键才核对期望纪元。
func (c *PersistentCanceller) Cancel(ctx context.Context, caller, key string, req CancelRequest,
) (CancelReceipt, error) {
	return application.Cancel(ctx, caller, key, req, commandUUID, c.guard, c.store)
}
