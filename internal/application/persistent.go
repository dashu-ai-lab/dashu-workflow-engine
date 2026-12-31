package application

import (
	"context"
	"encoding/json"
	"errors"

	"dashu-ai/workflow-engine/internal/domain"
)

// RunCoordinate 绑定租户、环境、运行及执行纪元，单独的运行 ID 不足以定位可写状态。
type RunCoordinate struct {
	TenantID       string
	EnvironmentRef string
	RunID          string
	Epoch          int64
}

// ExecutionOwner 携带当前租约持有者。适配器在每次状态写入时重新核验。
type ExecutionOwner struct {
	RunCoordinate
	OwnerRef string
}

// LocalProgress 只表达局部 DAG 的恢复游标。字段名称属于已有检查点编码契约。
type LocalProgress struct {
	Next    int                       `json:"next"`
	Pool    map[string]map[string]any `json:"pool"`
	Reached map[string]string         `json:"reached"`
}

// ExecutionJournal 按运行语义划分持久操作，不暴露连接、事务或按表的通用写接口。
// 实现负责锁后校验及事件原子提交，应用层不能根据读快照推断写入仍获准。
type ExecutionJournal interface {
	LoadDispatch(context.Context, ExecutionOwner) (Dispatch, error)
	OpenNode(context.Context, ExecutionOwner, string) (string, error)
	SkipNode(context.Context, ExecutionOwner, string) error
	FinishNode(context.Context, ExecutionOwner, string, State, string) error
	BeginResultWrite(context.Context, ExecutionOwner, json.RawMessage) error
	FreezeUnverifiedRun(context.Context, ExecutionOwner) error
	FinishRun(context.Context, ExecutionOwner, State, string) error
	FailRun(context.Context, ExecutionOwner, RunFailureCode) error
}

// CheckpointBoundary 只读回受信决定绑定的检查点，或在已完成节点边界暂停。
// 两种操作都不允许应用用任意对象引用或从头重跑替代。
type CheckpointBoundary interface {
	LoadProgress(context.Context, ExecutionOwner) (LocalProgress, error)
	PauseAtBoundary(context.Context, ExecutionOwner, Dispatch, string, LocalProgress) error
}

// ResultWriter 按原运行坐标幂等写成果。可见性取决于后续终态提交，不取决于对象是否存在。
type ResultWriter interface {
	StoreResult(context.Context, RunCoordinate, json.RawMessage) (string, error)
}

// PersistentRunner 消费已提交租约，不领取或续租；由协调端负责这些生命周期动作。
type PersistentRunner struct {
	journal     ExecutionJournal
	checkpoints CheckpointBoundary
	source      Source
	results     ResultWriter
	managed     *managedMCPPorts
}

// NewPersistentRunner 的出站协作者由宿主从同一个运行作用域装配。
func NewPersistentRunner(journal ExecutionJournal, checkpoints CheckpointBoundary,
	source Source, results ResultWriter,
) *PersistentRunner {
	return &PersistentRunner{journal: journal, checkpoints: checkpoints, source: source, results: results}
}

// ExecuteClaimed 只执行持久记录指向的版本和输入，不接受调用方临时覆盖。
func (s *PersistentRunner) ExecuteClaimed(ctx context.Context, owner ExecutionOwner) (string, error) {
	d, err := s.journal.LoadDispatch(ctx, owner)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithDeadline(ctx, d.Deadline)
	defer cancel()
	p, input, err := s.loadLocalPlan(ctx, owner, d)
	if err != nil {
		if owner.Epoch > 1 {
			return "", errors.Join(err, s.journal.FreezeUnverifiedRun(ctx, owner))
		}
		return "", s.fail(ctx, owner, err)
	}
	progress, err := s.readProgress(ctx, owner, p, input)
	if err != nil {
		return "", errors.Join(err, s.journal.FreezeUnverifiedRun(ctx, owner))
	}
	output, err := s.walkLocal(ctx, owner, d, p, progress)
	if err != nil {
		return "", err
	}
	return s.publishResult(ctx, owner, output)
}

// readProgress 只在首纪元创建空进度；后续纪元既不能补造前缀，也不能回退到首节点。
func (s *PersistentRunner) readProgress(
	ctx context.Context, owner ExecutionOwner, p *domain.Plan, input map[string]any,
) (LocalProgress, error) {
	if owner.Epoch == 1 {
		pool := map[string]map[string]any{p.StartID(): input}
		return LocalProgress{Pool: pool, Reached: map[string]string{}}, nil
	}
	progress, err := s.checkpoints.LoadProgress(ctx, owner)
	if err != nil {
		return LocalProgress{}, err
	}
	if !p.ValidPrefix(input, progress.Next, progress.Pool, progress.Reached) {
		return LocalProgress{}, ErrSnapshot
	}
	return progress, nil
}

// publishResult 先登记可能出站的原字节，才尝试写成果。未知结果不重写、不返回引用。
func (s *PersistentRunner) publishResult(
	ctx context.Context, owner ExecutionOwner, output json.RawMessage,
) (string, error) {
	if err := s.journal.BeginResultWrite(ctx, owner, output); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ref, err := s.results.StoreResult(ctx, owner.RunCoordinate, output)
	if err != nil || !domain.IsRef(ref) {
		return "", errors.Join(ErrUnknown, s.journal.FreezeUnverifiedRun(ctx, owner))
	}
	if err := s.journal.FinishRun(ctx, owner, Succeeded, ref); err != nil {
		// 提交应答丢失与确实回滚无法在此区分，不另开事务伪造成功或失败。
		return "", errors.Join(ErrUnknown, err)
	}
	return ref, nil
}

// loadLocalPlan 先校验封存版本和双摘要，再读取输入；无受管端口或非首纪元时拒绝外部图。
// 既有本地检查点不具备外部回执证据，不能用于恢复受管调用。
func (s *PersistentRunner) loadLocalPlan(ctx context.Context, owner ExecutionOwner,
	d Dispatch,
) (*domain.Plan, map[string]any, error) {
	version, err := s.source.LoadVersion(ctx, d)
	if err != nil {
		return nil, nil, safeSourceFailure(err)
	}
	p, err := domain.Compile(version, d.Binding, d.Purpose)
	if err != nil {
		return nil, nil, err
	}
	if p.HasExternalDependencies() && (s.managed == nil || owner.Epoch != 1) {
		return nil, nil, ErrDefinition
	}
	raw, err := s.source.LoadInput(ctx, d)
	if err != nil {
		return nil, nil, safeSourceFailure(err)
	}
	input, err := p.CheckInput(raw)
	return p, input, err
}

// walkLocal 只计算被激活的节点，仍为跳过分支持久记账。写失败后不可继续推进游标。
func (s *PersistentRunner) walkLocal(
	ctx context.Context, owner ExecutionOwner, d Dispatch, p *domain.Plan, progress LocalProgress,
) (json.RawMessage, error) {
	for index := progress.Next; index < p.StepCount(); index++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := p.StepAt(index)
		id := n.ID
		if !p.IsActive(id, progress.Reached) {
			if err := s.journal.SkipNode(ctx, owner, id); err != nil {
				return nil, err
			}
			continue
		}
		values, port, output, err := s.processLocalNode(ctx, owner, d, p, n, progress.Pool)
		if err != nil || output != nil {
			return output, err
		}
		progress.Reached[id], progress.Pool[id], progress.Next = port, values, index+1
		// 外部图不能借本地检查点恢复已完成调用；整图禁用该暂停路径。
		if !p.HasExternalDependencies() {
			if err := s.checkpoints.PauseAtBoundary(ctx, owner, d, id, progress); err != nil {
				return nil, err
			}
		}
	}
	return nil, s.fail(ctx, owner, ErrDefinition)
}

// processLocalNode 区分计算失败和持久写失败，只有前者能尝试写运行失败终态。
func (s *PersistentRunner) processLocalNode(
	ctx context.Context, owner ExecutionOwner, d Dispatch, p *domain.Plan, n domain.Step,
	pool map[string]map[string]any,
) (map[string]any, string, json.RawMessage, error) {
	id, err := s.journal.OpenNode(ctx, owner, n.ID)
	if err != nil {
		return nil, "", nil, err
	}
	if n.Type == "mcp_tool" {
		binding, raw, cause := s.prepareMCP(ctx, owner, d, p, n, id, pool)
		if cause != nil {
			return nil, "", nil, s.failNode(ctx, owner, id, cause)
		}
		values, err := s.executeMCP(ctx, binding, raw, n.TimeoutMS)
		return values, "", nil, err
	}
	values, port, cause := p.EvaluateLocal(n.ID, pool)
	var output json.RawMessage
	if cause == nil && n.Type == "end" {
		output, cause = domain.EncodePayload(values)
	}
	if cause != nil {
		return nil, "", nil, s.failNode(ctx, owner, id, cause)
	}
	err = s.journal.FinishNode(ctx, owner, id, Succeeded, "")
	return values, port, output, err
}

// failNode 只能用于尚无外部意图的计算或解析失败，不能收口已发送未知的节点。
func (s *PersistentRunner) failNode(ctx context.Context, owner ExecutionOwner, id string, cause error) error {
	if err := s.journal.FinishNode(ctx, owner, id, Failed, ""); err != nil {
		return errors.Join(cause, err)
	}
	return s.fail(ctx, owner, cause)
}

// fail 不把上下文结束转成业务失败；状态写仍受适配器的租约护栏约束。
func (s *PersistentRunner) fail(ctx context.Context, owner ExecutionOwner, cause error) error {
	if ctx.Err() != nil {
		return errors.Join(cause, ctx.Err())
	}
	if err := s.journal.FailRun(ctx, owner, runFailureCode(cause)); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}
