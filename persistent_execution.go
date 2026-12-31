package workflowengine

import (
	"context"

	"github.com/jackc/pgx/v5/pgtype"

	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/infrastructure/postgres"
)

// ExecutionOwner 标识可信调度器当前的租约持有者，不接收外部请求自报。
type ExecutionOwner = application.ExecutionOwner

// InvocationIntent 只携带经资源域解析的受管引用和请求摘要，不能存入业务正文。
type InvocationIntent = application.InvocationIntent

// InvocationOutcome 只允许记录已知结果或明确未知。已知结果须提供权威证据引用。
// 本仓不校验证据正文；调用方必须从可信适配器获取，不能接受客户端报称已发送。
type InvocationOutcome = application.InvocationOutcome

const (
	Confirmed = application.InvocationConfirmed
	NotSent   = application.InvocationNotSent
	Uncertain = application.InvocationUncertain
)

// PersistentExecution 保留可信调度器原有入口；数据库锁和写事务由 PostgreSQL 适配器负责。
// 不连接资源适配器或 HTTP。不得把仓库写入当成审批或最终网关准入。
type PersistentExecution struct{ store postgres.ExecutionStore }

// NewPersistentExecution 要求注入独立运行主库的事务端口。
func NewPersistentExecution(db StartDatabase) (*PersistentExecution, error) {
	if db == nil {
		return nil, ErrPermission
	}
	return &PersistentExecution{store: postgres.ExecutionStore{DB: db}}, nil
}

// OpenNode 仅启用 W1 单次根图节点；循环和节点重试不得借此绕过未知结果。
// 返回节点记录的要求是节点、运行水位和 NODE_STATE 事件均已提交。
func (r *PersistentExecution) OpenNode(ctx context.Context, owner ExecutionOwner, nodeID string) (string, error) {
	return r.openNode(ctx, owner, nodeID, string(Running))
}

// SkipNode 保留未选中路径的事实，但不登记任何变量或调用意图。
func (r *PersistentExecution) SkipNode(ctx context.Context, owner ExecutionOwner, nodeID string) error {
	_, err := r.openNode(ctx, owner, nodeID, "SKIPPED")
	return err
}

func (r *PersistentExecution) openNode(ctx context.Context, owner ExecutionOwner, nodeID, state string,
) (string, error) {
	if !isRef(nodeID) || !validExecutionOwner(owner) {
		return "", ErrInput
	}
	id, err := newID()
	if err != nil {
		return "", err
	}
	return r.store.OpenNode(ctx, owner, id, nodeID, state)
}

// RecordIntent 持久化节点的唯一 W1 调用意图；即使传入新调用 ID，
// 同一节点也不会创建第二条。只有后续单独的发送标记成功才可能出站。
func (r *PersistentExecution) RecordIntent(
	ctx context.Context, owner ExecutionOwner, nodeExecutionID string, intent InvocationIntent,
) (string, error) {
	if !validUUID(nodeExecutionID) || !validIntent(intent) || !validExecutionOwner(owner) {
		return "", ErrInput
	}
	return r.store.RecordIntent(ctx, owner, nodeExecutionID, intent)
}

// MarkDispatched 将原意图单次转换为在途。只有确认该次写成功，
// 并通过受管网关的实时准入，调用方才可发出一次物理请求；重复标记返回冲突。
func (r *PersistentExecution) MarkDispatched(
	ctx context.Context, owner ExecutionOwner, nodeExecutionID, invocationID string,
) error {
	if !validUUID(nodeExecutionID) || !isRef(invocationID) || !validExecutionOwner(owner) {
		return ErrInput
	}
	return r.store.MarkDispatched(ctx, owner, nodeExecutionID, invocationID)
}

// RecordOutcome 只允许在途调用记一份权威结果；没有结果证据时禁止伪造终态。
// 未知分支在同一事务清掉租约，并把节点和运行都置为待核对，不会重做调用。
func (r *PersistentExecution) RecordOutcome(
	ctx context.Context, owner ExecutionOwner, nodeExecutionID, invocationID string,
	outcome InvocationOutcome, evidenceRef string,
) error {
	if !validUUID(nodeExecutionID) || !isRef(invocationID) || !validExecutionOwner(owner) {
		return ErrInput
	}
	if outcome == Uncertain && evidenceRef == "" {
		return r.store.RecordUnknown(ctx, owner, nodeExecutionID, invocationID)
	}
	if !isRef(evidenceRef) || (outcome != Confirmed && outcome != NotSent) {
		return ErrInput
	}
	return r.store.RecordKnown(ctx, owner, nodeExecutionID, invocationID, string(outcome), evidenceRef)
}

// FinishNode 不会把尚未派发、在途或待核对的调用当成已处理。调用已证实未发送时，
// 只允许将节点标为失败。成功输出只能保存受管引用，不能直接存对象或日志。
func (r *PersistentExecution) FinishNode(
	ctx context.Context, owner ExecutionOwner, nodeExecutionID string, state State, resultRef string,
) error {
	if !validExecutionOwner(owner) || !validUUID(nodeExecutionID) || (state != Succeeded && state != Failed) ||
		resultRef != "" && (state != Succeeded || !isRef(resultRef)) {
		return ErrInput
	}
	return r.store.FinishNode(ctx, owner, nodeExecutionID, string(state), resultRef)
}

func validIntent(v InvocationIntent) bool {
	return isRef(v.InvocationID) && isRef(v.AuthorizationRef) && isRef(v.ResourceVersionRef) &&
		isRef(v.Action) && (v.ToolRef == "" || isRef(v.ToolRef)) &&
		isDigest(v.RequestDigest) && isRef(v.IdempotencyKey)
}

func validUUID(value string) bool {
	var id pgtype.UUID
	return isRef(value) && id.Scan(value) == nil
}

// 这里只核对坐标语法；实际持有者、纪元和有效期由锁后的数据库事实决定。
func validExecutionOwner(owner ExecutionOwner) bool {
	return validRunCoordinate(owner.RunCoordinate) && isRef(owner.OwnerRef)
}
