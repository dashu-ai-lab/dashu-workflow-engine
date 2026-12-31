package application

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"dashu-ai/workflow-engine/internal/domain"
)

// InvocationOutcome 是持久调用的事实，而不是厂商 HTTP 状态码。
// 未知不带证据；已知结论必须由可信适配器查证，不能由入站请求自报。
type InvocationOutcome string

const (
	InvocationConfirmed InvocationOutcome = "CONFIRMED"
	InvocationNotSent   InvocationOutcome = "NOT_SENT"
	InvocationUncertain InvocationOutcome = "RECOVERY_REQUIRED"
)

// InvocationJournal 复用父行锁保护的持久操作，单个节点只允许一个原意图。
// 与 ExecutionJournal 分离，使未接入真实受管调用的宿主不必假装支持该能力。
type InvocationJournal interface {
	RecordIntent(context.Context, ExecutionOwner, string, InvocationIntent) (string, error)
	MarkDispatched(context.Context, ExecutionOwner, string, string) error
	RecordOutcome(context.Context, ExecutionOwner, string, string, InvocationOutcome, string) error
}

// MCPResolution 是受管目录与在线授权解析的固定目标，不接受 DSL 自报只读资格。
// 适配器须核对接口摘要、版本及当前权限，不能用资源存在或名称推导授权。
type MCPResolution struct {
	Binding                                       MCPBinding
	ResourceVersionRef, ToolRef, AuthorizationRef string
	ReadOnly                                      bool
}

// MCPBinding 保留证明所需的完整坐标及原键。作为值传递，不包含凭据、业务正文或任意 URL。
type MCPBinding struct {
	Owner                                    ExecutionOwner
	TaskID, AttemptID, WorkflowID, VersionID string
	NodeID, NodeExecutionID                  string
	BudgetRef                                string
	Deadline                                 time.Time
	Dependency                               Dependency
	Intent                                   InvocationIntent
}

// ManagedMCP 严格分开目标解析、签发兑换和物理发送。
// Resolve 不签发调用凭据；Authorize 只在原意图已提交后签发兑换，不调用工具。
// 最终发送器必须经受管网关核验当前权限、预算与回执，不得直接访问厂商。
type ManagedMCP interface {
	Resolve(context.Context, Dispatch, MCPBinding) (MCPResolution, error)
	Authorize(context.Context, MCPBinding) (AuthorizedMCP, error)
}

// AuthorizedMCP 持有一次性、内存中的阶段凭据。Invoke 不得自动重试或续签；
// 调用者只有确认派发标记提交后才会进入该端口。
type AuthorizedMCP interface {
	Invoke(context.Context, MCPBinding, json.RawMessage) (MCPReceipt, error)
}

// MCPReceipt 仅由可信网关适配器交付，经核验原回执、实际结果与计量后产生。
// 明确未发送也需要权威证据，网络错误和普通 HTTP 拒绝本身不能作为证明。
type MCPReceipt struct {
	Binding                MCPBinding
	Outcome                InvocationOutcome
	EvidenceRef, ResultRef string
	ResultDigest           string
	Result                 json.RawMessage
}

type managedMCPPorts struct {
	journal InvocationJournal
	adapter ManagedMCP
}

// NewPersistentManagedRunner 是内部受管接线入口；正式宿主尚未注册真实 MCP 适配器。
// 不允许使用普通内存 MCP 端口代替原回执，恢复及能力目录仍由独立门禁控制。
func NewPersistentManagedRunner(journal ExecutionJournal, invocations InvocationJournal,
	checkpoints CheckpointBoundary, source Source, results ResultWriter, adapter ManagedMCP,
) (*PersistentRunner, error) {
	if journal == nil || invocations == nil || checkpoints == nil ||
		source == nil || results == nil || adapter == nil {
		return nil, ErrPermission
	}
	runner := NewPersistentRunner(journal, checkpoints, source, results)
	runner.managed = &managedMCPPorts{journal: invocations, adapter: adapter}
	return runner, nil
}

// prepareMCP 在意图提交前只做纯解析、参数约束和权威只读资格判定。
// 同一绑定的原请求摘要取实际发送 JSON，不从可变变量池重复构造。
func (s *PersistentRunner) prepareMCP(ctx context.Context, owner ExecutionOwner, d Dispatch,
	p *domain.Plan, n domain.Step, nodeExecutionID string, pool map[string]map[string]any,
) (MCPBinding, json.RawMessage, error) {
	dep, args, err := p.ResolveToolCall(n.ID, pool)
	if err != nil {
		return MCPBinding{}, nil, err
	}
	raw, err := domain.EncodePayload(args)
	if err != nil {
		return MCPBinding{}, nil, err
	}
	digest, err := domain.CanonicalDigest(raw)
	if err != nil {
		return MCPBinding{}, nil, ErrInput
	}
	id, err := NewID()
	if err != nil {
		return MCPBinding{}, nil, err
	}
	binding := MCPBinding{Owner: owner, TaskID: d.TaskID, AttemptID: d.AttemptID,
		WorkflowID: d.Binding.WorkflowID, VersionID: d.Binding.VersionID, NodeID: n.ID,
		NodeExecutionID: nodeExecutionID, Dependency: dep, BudgetRef: d.BudgetRef, Deadline: d.Deadline,
		Intent: InvocationIntent{InvocationID: id, IdempotencyKey: id,
			Action: dep.Action, RequestDigest: digest}}
	// 解析响应必须回显原节点和已分配的调用坐标；不能复用其他节点的解析许可。
	resolved, err := s.managed.adapter.Resolve(ctx, d, binding)
	if err != nil || !validMCPResolution(resolved, binding) {
		return MCPBinding{}, nil, ErrPermission
	}
	binding.Intent.AuthorizationRef = resolved.AuthorizationRef
	binding.Intent.ResourceVersionRef = resolved.ResourceVersionRef
	binding.Intent.ToolRef = resolved.ToolRef
	return binding, raw, nil
}

func validMCPResolution(v MCPResolution, b MCPBinding) bool {
	return v.ReadOnly && v.Binding == b && domain.IsRef(v.ResourceVersionRef) &&
		domain.IsRef(v.AuthorizationRef) && domain.IsRef(v.ToolRef)
}

// executeMCP 不在提交结果不明时尝试补造意图或再次派发。
// 未到发送闸门的错误保留原纪元供查证，不能据此声称已成功取消或未签发。
func (s *PersistentRunner) executeMCP(ctx context.Context, b MCPBinding, raw json.RawMessage,
	timeoutMS int,
) (map[string]any, error) {
	j, owner, node, invocation := s.managed.journal, b.Owner, b.NodeExecutionID, b.Intent.InvocationID
	id, err := j.RecordIntent(ctx, owner, node, b.Intent)
	if err != nil || id != invocation {
		return nil, s.freezeMCP(ctx, owner)
	}
	timeout := 10 * time.Second
	if timeoutMS > 0 {
		timeout = time.Duration(timeoutMS) * time.Millisecond
	}
	callCtx, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	sender, err := s.managed.adapter.Authorize(callCtx, b)
	if err != nil || sender == nil || callCtx.Err() != nil {
		return nil, s.freezeMCP(ctx, owner)
	}
	if err := j.MarkDispatched(callCtx, owner, node, invocation); err != nil {
		return nil, s.freezeMCP(ctx, owner)
	}
	if callCtx.Err() != nil {
		return nil, s.unknownMCP(ctx, b)
	}
	receipt, err := sender.Invoke(callCtx, b, raw)
	if err != nil {
		return nil, s.unknownMCP(ctx, b)
	}
	return s.applyMCPReceipt(ctx, b, receipt)
}

// freezeMCP 仍由活动租约与取消护栏约束。若租约已失效，队列收口原纪元；
// 不使用脱离原运行上下文的写入强行覆盖已经获准的取消。
func (s *PersistentRunner) freezeMCP(ctx context.Context, owner ExecutionOwner) error {
	return errors.Join(ErrUnknown, s.journal.FreezeUnverifiedRun(ctx, owner))
}

// unknownMCP 将在途调用、节点及运行一并冻结，保留原键以便跨进程查证。
func (s *PersistentRunner) unknownMCP(ctx context.Context, b MCPBinding) error {
	return errors.Join(ErrUnknown, s.managed.journal.RecordOutcome(ctx, b.Owner, b.NodeExecutionID,
		b.Intent.InvocationID, InvocationUncertain, ""))
}

// applyMCPReceipt 先校验全部坐标和结果摘要，再提交回执及节点事实。
// 任何写响应不明都停止推进，绝不重新调用网关或把未提交的变量交给后继节点。
func (s *PersistentRunner) applyMCPReceipt(ctx context.Context, b MCPBinding, r MCPReceipt) (map[string]any, error) {
	values, ok := checkedMCPResult(b, r)
	if !ok {
		return nil, s.unknownMCP(ctx, b)
	}
	if err := s.managed.journal.RecordOutcome(ctx, b.Owner, b.NodeExecutionID,
		b.Intent.InvocationID, r.Outcome, r.EvidenceRef); err != nil {
		return nil, errors.Join(ErrUnknown, err)
	}
	if r.Outcome == InvocationNotSent {
		if err := s.journal.FinishNode(ctx, b.Owner, b.NodeExecutionID, Failed, ""); err != nil {
			return nil, errors.Join(ErrUnknown, err)
		}
		return nil, s.fail(ctx, b.Owner, ErrNotSent)
	}
	if err := s.journal.FinishNode(ctx, b.Owner, b.NodeExecutionID, Succeeded, r.ResultRef); err != nil {
		return nil, errors.Join(ErrUnknown, err)
	}
	return values, nil
}

// checkedMCPResult 不把回执引用当作证明内容。只有可信端口通过且坐标完全回显、
// 正文符合摘要和展开预算时才形成后继变量；其他回包均视为未知。
func checkedMCPResult(b MCPBinding, r MCPReceipt) (map[string]any, bool) {
	if r.Binding != b || !domain.IsRef(r.EvidenceRef) {
		return nil, false
	}
	if r.Outcome == InvocationNotSent {
		return nil, r.ResultRef == "" && r.ResultDigest == "" && len(r.Result) == 0
	}
	if r.Outcome != InvocationConfirmed || !domain.IsRef(r.ResultRef) ||
		!domain.MatchesDigest(r.Result, r.ResultDigest) {
		return nil, false
	}
	var result any
	if domain.DecodeJSON(r.Result, &result) != nil {
		return nil, false
	}
	values := map[string]any{"result": result}
	return values, domain.FitsPayload(values)
}
