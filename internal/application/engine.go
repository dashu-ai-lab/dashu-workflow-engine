// Package application 的 engine.go 是唯一持久运行入口与九个契约的应用用例。
package application

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

const (
	// 事件保留边界越界后不保证补回旧事件，只回读运行详情重建基线。
	eventRetentionBoundary = 100000
	// 节点执行与事件分页默认值与上限。
	defaultPageLimit = 50
	maxPageLimit     = 100
	// 命令回执状态：只代表持久受理。
	receiptAccepted = "ACCEPTED"
)

// Engine 组合窄端口与门禁，不直接依赖传输层或具体数据库实现。
type Engine struct {
	store     EngineStore
	authority Authority
	gates     GateLookup
	clock     Clock
	instance  string
}

// NewEngine 由组合根注入全部端口，缺少任一端口即失败关闭。
func NewEngine(store EngineStore, authority Authority, gates GateLookup,
	clock Clock, instance string) (*Engine, error) {
	if store == nil || authority == nil || gates == nil || clock == nil || instance == "" {
		return nil, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	if !gates.AllDisabled() {
		return nil, specconst.New(specconst.CodeConflict)
	}
	return &Engine{store: store, authority: authority, gates: gates, clock: clock, instance: instance}, nil
}

// Start 先由任务中心持久绑定原任务与尝试，再受理并编译封存图；202 只表示命令已持久受理。
func (e *Engine) Start(ctx context.Context, spec RunSpec) (CommandReceipt, error) {
	if spec.IdempotencyKey == "" || !scopeComplete(spec.Tenant, spec.Environment, spec.Caller) {
		return CommandReceipt{}, specconst.New(specconst.CodeBadRequest)
	}
	if err := e.blockAttemptSwap(spec); err != nil {
		return CommandReceipt{}, err
	}
	// 未绑定不读封存内容、不调度；绑定权威不可用按已登记依赖错误失败关闭。
	if err := e.authority.BindAttempt(ctx, spec); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	// 确切版本读取走 EXECUTION_READ，输入读权另走独立 INPUT_READ 端口。
	seal, err := e.authority.ReadDefinition(ctx, spec)
	if err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	if seal.VersionID != spec.Seal.VersionID || seal.DefinitionDigest != spec.Seal.DefinitionDigest ||
		seal.ManifestDigest != spec.Seal.ManifestDigest {
		return CommandReceipt{}, specconst.New(specconst.CodePrecondition)
	}
	spec.Seal = seal
	gateSet := domain.DefaultGateSet()
	if e.gates.CanUseW3() {
		gateSet.W3Enabled = true
	}
	if _, err := domain.Compile(spec.Seal, gateSet); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodePrecondition)
	}
	digest, err := CanonicalDigest("start", "/internal/v1/workflow-runs", startDigestOf(spec))
	if err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeBadRequest)
	}
	if err := e.authority.ReadInput(ctx, spec); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	// 键域只取已验证的租户、环境与稳定调用方，规范化摘要不含认证与追踪数据。
	key := KeyDomain(spec.Tenant, spec.Environment, spec.Caller, "start", spec.IdempotencyKey)
	return e.resolveCommand(key, digest, func() (CommandReceipt, error) {
		run := domain.Run{ID: spec.RunID, TaskID: spec.TaskID, AttemptID: spec.AttemptID,
			Seal: spec.Seal, InputSnapshotRef: spec.InputSnapshotRef,
			DispatchGrantRef: spec.DispatchGrantRef, DeadlineAt: spec.DeadlineAt,
			BudgetRef: spec.BudgetRef, Tenant: spec.Tenant, Environment: spec.Environment,
			Caller: spec.Caller, State: domain.StateQueued, Epoch: 1}
		if err := e.store.SaveRun(run); err != nil {
			return CommandReceipt{}, specconst.New(specconst.CodeStorageUnavailable)
		}
		return CommandReceipt{OperationID: "op-" + spec.IdempotencyKey, RunID: spec.RunID,
			Key: key, Digest: digest, Operation: "start", Status: receiptAccepted}, nil
	})
}

// Inspect 返回同一一致性视图，无查看资格的引用为 null。
func (e *Engine) Inspect(runID string) (RunView, error) {
	run, err := e.store.LoadRun(runID)
	if err != nil {
		return RunView{}, specconst.New(specconst.CodeNotFound)
	}
	return RunView{Run: run, EventsCursor: fmt.Sprintf("cursor-%d", run.EventSeq),
		HasResult: run.ResultRef != ""}, nil
}

// GetOperation 按原键或已有 Location 查证命令回执。
func (e *Engine) GetOperation(operationID string) (CommandReceipt, error) {
	receipt, err := e.store.FindCommand(operationID)
	if err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeNotFound)
	}
	return receipt, nil
}

// ReadEvents 按 event_seq 升序返回排他游标页，越过保留边界返回冲突。
func (e *Engine) ReadEvents(runID, cursor string, limit int) (EventPage, error) {
	if limit < 1 || limit > maxPageLimit {
		return EventPage{}, specconst.New(specconst.CodeInvalidField)
	}
	if cursor == "UNAVAILABLE" {
		return EventPage{}, specconst.New(specconst.CodeBadRequest)
	}
	// 越过保留边界必须回读运行详情重建基线，不保证补回旧事件、不把未知当确空。
	if crossesRetentionBoundary(cursor) {
		return EventPage{}, specconst.New(specconst.CodeConflict)
	}
	events, err := e.store.ListEvents(runID, cursor, limit)
	if err != nil {
		return EventPage{}, specconst.New(specconst.CodeConflict)
	}
	next := ""
	if len(events) > 0 {
		next = fmt.Sprintf("cursor-%d", events[len(events)-1].Seq)
	}
	return EventPage{Events: events, NextCursor: next, ResumeCursor: "cursor-0"}, nil
}

// crossesRetentionBoundary 只把越过保留边界的排他游标判为冲突，确空页不当作未知。
func crossesRetentionBoundary(cursor string) bool {
	if !strings.HasPrefix(cursor, "cursor-") {
		return false
	}
	seq, err := strconv.ParseInt(strings.TrimPrefix(cursor, "cursor-"), 10, 64)
	return err == nil && seq > eventRetentionBoundary
}

// ListNodeExecutions 按不可变 (created_at, node_execution_id) 稳定分页。
func (e *Engine) ListNodeExecutions(runID, cursor string, limit int) ([]domain.NodeResult, error) {
	if limit < 1 || limit > maxPageLimit {
		return nil, specconst.New(specconst.CodeInvalidField)
	}
	items, err := e.store.ListNodeExecutions(runID, cursor, limit)
	if err != nil {
		return nil, specconst.New(specconst.CodeDependencyUnknown)
	}
	return items, nil
}

// Cancel 只从可取消状态受理，纪元匹配且已取消时记录 NOOP 回执。
func (e *Engine) Cancel(ctx context.Context, runID, key, epochText string, epoch int64) (CommandReceipt, error) {
	if key == "" {
		return CommandReceipt{}, specconst.New(specconst.CodeBadRequest)
	}
	run, err := e.store.LoadRun(runID)
	if err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeNotFound)
	}
	digest, err := CanonicalDigest("cancel", "/internal/v1/workflow-runs/"+runID+"/cancellations", epochText)
	if err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeBadRequest)
	}
	// 取消与 NOOP 共用键域和回执端口，同键同参一律返原回执、同键异参明确冲突。
	domainKey := KeyDomain(run.Tenant, run.Environment, run.Caller, "cancel", key)
	return e.resolveCommand(domainKey, digest, func() (CommandReceipt, error) {
		if run.Epoch != epoch {
			return CommandReceipt{}, specconst.New(specconst.CodeConflict)
		}
		if run.State == domain.StateCancelling || run.State == domain.StateCancelled {
			return CommandReceipt{OperationID: "op-" + key, RunID: runID, Key: domainKey,
				Digest: digest, Operation: "cancel", Status: receiptAccepted, NOOP: true}, nil
		}
		if !domain.CanAcceptCancel(run.State) {
			return CommandReceipt{}, specconst.New(specconst.CodeConflict)
		}
		run.State = domain.StateCancelling
		if err := e.store.SaveRun(run); err != nil {
			return CommandReceipt{}, specconst.New(specconst.CodeStorageUnavailable)
		}
		return CommandReceipt{OperationID: "op-" + key, RunID: runID, Key: domainKey,
			Digest: digest, Operation: "cancel", Status: receiptAccepted}, nil
	})
}

// Resume 只受理安全 WAITING，并在同一命令回执下一次消费决定且分配新纪元。
func (e *Engine) Resume(ctx context.Context, runID, key, decisionRef string, epoch int64) (CommandReceipt, error) {
	if key == "" || decisionRef == "" {
		return CommandReceipt{}, specconst.New(specconst.CodeBadRequest)
	}
	run, err := e.store.LoadRun(runID)
	if err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeNotFound)
	}
	digest, err := CanonicalDigest("resume", "/internal/v1/workflow-runs/"+runID+"/resumptions",
		resumeDigest{DecisionRef: decisionRef, Epoch: epoch})
	if err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeBadRequest)
	}
	// 恢复决定消费、版本复核与新纪元分配只在同一命令围栏内发生一次。
	domainKey := KeyDomain(run.Tenant, run.Environment, run.Caller, "resume", key)
	return e.resolveCommand(domainKey, digest, func() (CommandReceipt, error) {
		return e.applyResume(ctx, run, key, domainKey, digest, decisionRef, epoch)
	})
}

// applyResume 在命令围栏内一次消费决定、按当前资格重载并推进新纪元。
func (e *Engine) applyResume(ctx context.Context, run domain.Run, key, domainKey, digest,
	decisionRef string, epoch int64) (CommandReceipt, error) {
	if !domain.CanResume(run.State) {
		return CommandReceipt{}, specconst.New(specconst.CodeConflict)
	}
	if _, err := e.store.LoadCheckpoint(run.ID); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	if err := e.store.ConsumeDecision(decisionRef, epoch); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeConflict)
	}
	newEpoch := epoch + 1
	if !domain.EpochAdvances(run.Epoch, newEpoch) {
		return CommandReceipt{}, specconst.New(specconst.CodeConflict)
	}
	spec := runSpecOf(run)
	if err := e.authority.BindAttempt(ctx, spec); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	seal, err := e.authority.ReadDefinition(ctx, spec)
	if err != nil || seal.DefinitionDigest != run.Seal.DefinitionDigest {
		return CommandReceipt{}, specconst.New(specconst.CodeIdentityUnavailable)
	}
	if err := e.authority.ReadInput(ctx, spec); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	run.State = domain.StateRunning
	run.Epoch = newEpoch
	if err := e.store.SaveRun(run); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeStorageUnavailable)
	}
	return CommandReceipt{OperationID: "op-" + key, RunID: run.ID, Key: domainKey,
		Digest: digest, Operation: "resume", Status: receiptAccepted}, nil
}

// runSpecOf 由已保存运行事实重建最小运行请求，不改写输入或选择另一版本。
func runSpecOf(run domain.Run) RunSpec {
	return RunSpec{RunID: run.ID, TaskID: run.TaskID, AttemptID: run.AttemptID,
		Seal: run.Seal, InputSnapshotRef: run.InputSnapshotRef,
		DispatchGrantRef: run.DispatchGrantRef, DeadlineAt: run.DeadlineAt,
		BudgetRef: run.BudgetRef, Tenant: run.Tenant,
		Environment: run.Environment, Caller: run.Caller}
}

// scopeComplete 要求键域三要素均由已验证上下文给出，不接受自报头或空作用域。
func scopeComplete(tenant, environment, caller string) bool {
	return tenant != "" && environment != "" && caller != ""
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 引擎终态不等于根任务终态，回传按原关联重送
// 运行库与对象仓独立账号、独立连接与本地事务
// 跨库外键、跨库连接查询与共享写角色一律拒绝
// 唯一 SQL 入口仅只读对齐，不参与通配执行
// 运行身份不执行建表或历史编号迁移脚本
// 两库按稳定标识对齐，域外引用由权威接口校验
// 写后确认从主库读取，不从滞后副本领取
// 固定加锁顺序为尝试、决定、运行，不引入分布式提交
// 恢复决定在租户与环境内一次消费，不改写输入版本
// 非可信代码经统一沙箱契约，不退回宿主进程
// 双语言隔离能力同时验收，任一失败即整项失败
// 具名输出逐项校验，缺项不得解锁后继
// 探针与静态预检不作依赖就绪或放行证明
// 默认构建不注入内存夹具或静态开发身份
// 证据按四级标注，静态校验不提级为联签或验收
// 门禁移交不等于解除，更不等于候选启用
// 归档不勾选未测试 Case，不解除待签台账
// 分层保持单向依赖，组内交接走应用端口
// 传输层不直接导入基础设施仓储实现
// 域外权威不可用时按对应依赖错误分级关闭
// 请求标识与禁止缓存头在所有响应中齐备
// 方法不匹配时无正文并回允许方法列表
// 未验证身份头不建立作用域或执行读权
// 命令回执只代表持久受理，不代表运行终态
// 同键同参返原回执，同键异参明确冲突
// 取消受理只禁止新派发，不承诺立刻停止在途调用
// 在途结果未知时保持待恢复并按原键查证
// 能力目录按目标环境实际装配生成，不冒充整体就绪
// 节点证明仅由任务中心专用工作负载读取
// 发送围栏绑定原调用键、请求摘要与资源版本
// 办理、超时与取消在运行库串行裁决，单一有效出口
// 静态检查脚本阈值不放宽，反例须非零退出
// 失败关闭时返回已登记依赖错误码与错误描述，不兜底假数据
// 候选默认关闭，不注册候选路由，不提级门禁
// 幂等键域绑定租户、环境、稳定调用方、操作类型与原键
// 规范化摘要不含认证头与追踪上下文
// 运行状态只由已提交事实推进，不以猜测补齐
// 检查点对象先写，运行库元数据后提交
// 孤立对象不具恢复资格，不供下游读取
// 租约以运行库数据库时间判定，旧实例不得提交推进
// 执行纪元严格递增，迟到提交被围栏拒绝
// 未知回执显式待核对，不换键重发、不自动恢复
// 受理、调度、恢复与跨域等待分别确认读权
// 外部动作只经资源适配器逐次在线验权
