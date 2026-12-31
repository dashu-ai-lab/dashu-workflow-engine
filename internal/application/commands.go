package application

import (
	"context"
	"time"

	"dashu-ai/workflow-engine/internal/domain"
)

// NormalizeUUID 保留接入层既有 UUID 文本口径，不让应用层依赖数据库驱动。
type NormalizeUUID func(string) (string, bool)

// CommandKey 传递在线验权后的调用者、原键及规范请求摘要。租户环境取自命令本身。
type CommandKey struct {
	Caller string
	Key    string
	Digest string
}

// StartReceipt 是运行、回执和首事件一并提交后的受理事实，不表示执行已成功。
type StartReceipt struct {
	OperationID string `json:"operation_id"`
	RunID       string `json:"run_id"`
	Kind        string `json:"kind"`
	Status      string `json:"status"`
}

// CommandReceipt 是不可变的受理回执；HTTPStatus 保存原回执运输语义，不进入正文。
type CommandReceipt struct {
	OperationID string `json:"operation_id"`
	RunID       string `json:"run_id"`
	Kind        string `json:"kind"`
	Status      string `json:"status"`
	HTTPStatus  int    `json:"-"`
}

// DispatchAuthority 只验派发，不让启动用例持有节点调用权限端口。
type DispatchAuthority interface {
	AuthorizeDispatch(context.Context, Dispatch) error
}

// StartStore 原子处理尝试与原键，提交未知时不能返回刚生成的运行引用。
type StartStore interface {
	AcceptStart(context.Context, CommandKey, Dispatch) (StartReceipt, error)
}

// ValidPersistentStart 对持久入口校验版本 ID；不把此约束扩展到进程内验证器。
func ValidPersistentStart(caller, key string, d Dispatch, normalize NormalizeUUID) bool {
	if !domain.IsRef(caller) || !ValidDispatch(key, d) || d.BudgetRef != "" && !domain.IsRef(d.BudgetRef) {
		return false
	}
	_, workflowOK := normalize(d.Binding.WorkflowID)
	_, versionOK := normalize(d.Binding.VersionID)
	return workflowOK && versionOK
}

// Start 先验权，再将规范命令交给原子受理端；同键重放也走在线鉴权。
func Start(ctx context.Context, caller, key string, d Dispatch, normalize NormalizeUUID,
	guard DispatchAuthority, store StartStore,
) (StartReceipt, error) {
	d.Deadline = d.Deadline.UTC().Truncate(time.Microsecond)
	if !ValidPersistentStart(caller, key, d, normalize) {
		return StartReceipt{}, ErrInput
	}
	if err := guard.AuthorizeDispatch(ctx, d); err != nil {
		return StartReceipt{}, CommandAuthorizationError(err)
	}
	// 可轮换的派发引用不参与去重，但原始引用须在前一步完成在线验权。
	semantic := d
	semantic.GrantRef = ""
	command, err := prepareKey(caller, key, semantic)
	if err != nil {
		return StartReceipt{}, err
	}
	return store.AcceptStart(ctx, command, d)
}

// CancelRequest 绑定运行、期望纪元和治理决定，不能覆盖派发内容。
type CancelRequest struct {
	Run         RunCoordinate
	DecisionRef string
}

// CancelGuard 验证调用方与治理决定；不能用派发引用替代取消授权。
type CancelGuard interface {
	AuthorizeCancel(context.Context, string, CancelRequest) error
}

// CancelStore 在同一运行父行锁下处理原键、取消状态、回执和事件。
type CancelStore interface {
	AcceptCancel(context.Context, CommandKey, CancelRequest) (CommandReceipt, error)
}

// Cancel 先规范化运行标识并核验权威，再进入持久取消；不在持久事务内查权威。
func Cancel(ctx context.Context, caller, key string, req CancelRequest, normalize NormalizeUUID,
	guard CancelGuard, store CancelStore,
) (CommandReceipt, error) {
	if !validCommandRefs(caller, key, req.DecisionRef) || !normalizeRun(&req.Run, normalize) {
		return CommandReceipt{}, ErrInput
	}
	if err := guard.AuthorizeCancel(ctx, caller, req); err != nil {
		return CommandReceipt{}, CommandAuthorizationError(err)
	}
	command, err := prepareKey(caller, key, req)
	if err != nil {
		return CommandReceipt{}, err
	}
	return store.AcceptCancel(ctx, command, req)
}

// prepareKey 不将持久端的错误转成允许；摘要失败时命令不能入库。
func prepareKey(caller, key string, semantic any) (CommandKey, error) {
	digest, err := domain.MarshalDigest(semantic)
	return CommandKey{Caller: caller, Key: key, Digest: digest}, err
}

func validCommandRefs(caller, key, decision string) bool {
	return domain.IsRef(caller) && domain.IsRef(key) && domain.IsRef(decision)
}

// normalizeRun 只做结构检查，不把运行坐标当作身份凭据或写入授权。
func normalizeRun(run *RunCoordinate, normalize NormalizeUUID) bool {
	if run.Epoch <= 0 || !domain.IsRef(run.TenantID) ||
		!domain.IsRef(run.EnvironmentRef) || !domain.IsRef(run.RunID) {
		return false
	}
	id, ok := normalize(run.RunID)
	if ok {
		run.RunID = id
	}
	return ok
}
