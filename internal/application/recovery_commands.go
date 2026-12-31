package application

import (
	"context"
	"time"

	"dashu-ai/workflow-engine/internal/domain"
)

// ResumeRequest 不允许换版本、换输入或指定下一节点。
type ResumeRequest struct {
	Run          RunCoordinate
	CheckpointID string
	DecisionRef  string
}

// ResumeGuard 核验决定、调用方、作用域、检查点与当前权限。
type ResumeGuard interface {
	AuthorizeResume(context.Context, string, ResumeRequest) error
}

// CheckedCheckpoint 记录对象校验所见的精确元数据，提交时由持久端锁后重读比较。
// 不携带对象正文；它既不是授权凭据，也不表示新纪元已经生效。
type CheckedCheckpoint struct {
	ID       string
	Run      RunCoordinate
	Sequence int64
	Binding  Binding
	InputRef string
	Ref      string
	Digest   string
	Schema   string
	Deadline time.Time
}

// ResumeStore 区分无回执与读失败；仅在无回执时应用层才去校验对象。
// AcceptResume 保留锁后重读回执、截止复核及一次性决定消费。
type ResumeStore interface {
	FindResumeReceipt(context.Context, CommandKey, RunCoordinate) (CommandReceipt, bool, error)
	CheckResumeSnapshot(context.Context, ResumeRequest) (CheckedCheckpoint, error)
	AcceptResume(context.Context, CommandKey, ResumeRequest, CheckedCheckpoint) (CommandReceipt, error)
}

// NormalizeResumeRequest 与 HTTP 对象鉴权共用同一规范化，防止查找和受理指向不同对象。
func NormalizeResumeRequest(req *ResumeRequest, normalize NormalizeUUID) bool {
	run := req.Run
	if !domain.IsRef(req.CheckpointID) || !domain.IsRef(req.DecisionRef) || !normalizeRun(&run, normalize) {
		return false
	}
	cp, ok := normalize(req.CheckpointID)
	if ok {
		req.Run, req.CheckpointID = run, cp
	}
	return ok
}

// Resume 只按原决定恢复安全暂停。重放必须验权，但不依赖历史对象现在仍可读取。
func Resume(ctx context.Context, caller, key string, req ResumeRequest, normalize NormalizeUUID,
	guard ResumeGuard, store ResumeStore,
) (CommandReceipt, error) {
	if !validCommandRefs(caller, key, req.DecisionRef) || !NormalizeResumeRequest(&req, normalize) {
		return CommandReceipt{}, ErrInput
	}
	if err := guard.AuthorizeResume(ctx, caller, req); err != nil {
		return CommandReceipt{}, CommandAuthorizationError(err)
	}
	command, err := prepareKey(caller, key, req)
	if err != nil {
		return CommandReceipt{}, err
	}
	if receipt, found, err := store.FindResumeReceipt(ctx, command, req.Run); found || err != nil {
		return receipt, err
	}
	checked, err := store.CheckResumeSnapshot(ctx, req)
	if err != nil {
		// 校验期间并发赢家可能已提交，不使用对象的当前状态覆盖原回执。
		if original, found, readErr := store.FindResumeReceipt(ctx, command, req.Run); found || readErr != nil {
			return original, readErr
		}
		return CommandReceipt{}, err
	}
	return store.AcceptResume(ctx, command, req, checked)
}

// CommittedResultProof 绑定权威已确认的成果及原出站字节摘要，不接受重编码正文替代。
type CommittedResultProof struct {
	Run          RunCoordinate
	OutputDigest string
	ResultRef    string
	ProofRef     string
}

// ResultProofReader 仅查询受管成果的提交证明，不写入、重发或补偿。
type ResultProofReader interface {
	ReadCommittedResult(context.Context, RunCoordinate, string) (CommittedResultProof, error)
}

// ResultReconciliationRequest 的声明不是证据，必须独立读取受管成果服务。
type ResultReconciliationRequest struct {
	Expected    CommittedResultProof
	DecisionRef string
}

// ResultReconciliationGuard 每次校验治理决定与完整证明绑定，同键重放也不例外。
type ResultReconciliationGuard interface {
	AuthorizeResultReconciliation(context.Context, string, ResultReconciliationRequest) error
}

// ResultReconciliationStore 只收口原纪元；实现须锁后核对原输出摘要及状态。
type ResultReconciliationStore interface {
	FindResultReceipt(context.Context, CommandKey, RunCoordinate) (CommandReceipt, bool, error)
	AcceptResultReconciliation(context.Context, CommandKey, ResultReconciliationRequest) (CommandReceipt, error)
}

// ReconcileResult 在事务外查证；证据缺失或错配只保留待核对，不调度也不写成果。
func ReconcileResult(ctx context.Context, caller, key string, req ResultReconciliationRequest,
	normalize NormalizeUUID, guard ResultReconciliationGuard, proof ResultProofReader,
	store ResultReconciliationStore,
) (CommandReceipt, error) {
	p := &req.Expected
	if !validCommandRefs(caller, key, req.DecisionRef) || !normalizeRun(&p.Run, normalize) ||
		!domain.IsDigest(p.OutputDigest) || !domain.IsRef(p.ResultRef) || !domain.IsRef(p.ProofRef) {
		return CommandReceipt{}, ErrInput
	}
	if err := guard.AuthorizeResultReconciliation(ctx, caller, req); err != nil {
		return CommandReceipt{}, CommandAuthorizationError(err)
	}
	command, err := prepareKey(caller, key, req)
	if err != nil {
		return CommandReceipt{}, err
	}
	if receipt, found, err := store.FindResultReceipt(ctx, command, p.Run); found || err != nil {
		return receipt, err
	}
	actual, err := proof.ReadCommittedResult(ctx, p.Run, p.ProofRef)
	if err != nil || actual != *p {
		if original, found, readErr := store.FindResultReceipt(ctx, command, p.Run); found || readErr != nil {
			return original, readErr
		}
		// 不透传成果权威错误；原运行仍待核对。
		return CommandReceipt{}, ErrUnknown
	}
	return store.AcceptResultReconciliation(ctx, command, req)
}
