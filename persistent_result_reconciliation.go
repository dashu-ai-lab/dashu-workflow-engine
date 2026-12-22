package workflowengine

import (
	"context"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/infrastructure/postgres"
)

// CommittedResultProof 描述成果权威已确认归属、内容和发布资格的不可变提交证明。
// 摘要必须对应 Engine 原先发送的字节，不允许从可修改对象或重新编码的正文推断。
type CommittedResultProof = application.CommittedResultProof

// ResultProofReader 只查询成果权威，不写入、不补偿。
type ResultProofReader = application.ResultProofReader

// ResultReconciliationRequest 声明治理决定批准的完整证明；声明本身不构成证据。
type ResultReconciliationRequest = application.ResultReconciliationRequest

// ResultReconciliationGuard 每次在线验证调用方、决定和证明的完整绑定。
type ResultReconciliationGuard = application.ResultReconciliationGuard

// PersistentResultReconciler 仅收口本地根图，无调度器或成果写入依赖。
type PersistentResultReconciler struct {
	store postgres.ResultReconciliationStore
	guard ResultReconciliationGuard
	proof ResultProofReader
}

// NewPersistentResultReconciler 明确分离治理授权与成果证明，不提供允许式默认值。
func NewPersistentResultReconciler(
	db SchedulerDatabase, guard ResultReconciliationGuard, proof ResultProofReader,
) (*PersistentResultReconciler, error) {
	if db == nil || guard == nil || proof == nil {
		return nil, ErrPermission
	}
	return &PersistentResultReconciler{
		store: postgres.ResultReconciliationStore{DB: db}, guard: guard, proof: proof,
	}, nil
}

// ReconcileResult 先验权，再返回原回执或向成果权威查证；网络调用全部在父行锁外。
// 同键重放不依赖成果端再次响应，证据错误期间也优先读回可能已提交的并发原回执。
func (s *PersistentResultReconciler) ReconcileResult(
	ctx context.Context, caller, key string, req ResultReconciliationRequest,
) (CommandReceipt, error) {
	return application.ReconcileResult(ctx, caller, key, req, commandUUID, s.guard, s.proof, s.store)
}
