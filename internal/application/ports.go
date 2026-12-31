// Package application 定义由调用方给出实现的窄端口与用例，不导入任何基础设施实现。
package application

import (
	"context"
	"errors"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
)

// 身份权威返回的区分类别：不可用一律失败关闭，不伪装成 403 拒绝。
var (
	ErrUnauthenticated  = errors.New("缺少有效凭据")
	ErrAudienceMismatch = errors.New("受众或动作不匹配")
)

// RunSpec 是 Start 内部能力的最小运行请求，启动授权不得兑换网关凭据。
// 绑定事实由权威端口在线确认，传输层不得预置绑定标志或自报作用域。
type RunSpec struct {
	RunID            string
	TaskID           string
	AttemptID        string
	Seal             domain.Seal
	InputSnapshotRef string
	DispatchGrantRef string
	DeadlineAt       string
	BudgetRef        string
	IdempotencyKey   string
	Tenant           string
	Environment      string
	Caller           string
}

// CommandReceipt 是命令持久受理的回执，202 不代表运行终态。
type CommandReceipt struct {
	OperationID string
	RunID       string
	Key         string
	Digest      string
	Operation   string
	Status      string
	NOOP        bool
}

// RunView 是运行详情一致性视图，无资格的引用返回 null。
type RunView struct {
	Run          domain.Run
	EventsCursor string
	HasResult    bool
}

// EventPage 是事件读侧结果，游标绑定运行、身份与可见范围。
type EventPage struct {
	Events       []domain.Event
	NextCursor   string
	ResumeCursor string
}

// EngineStore 是运行库本地事务端口；跨库 JOIN、共享写角色与跨领域事务均不走此端口。
type EngineStore interface {
	FindCommand(key string) (CommandReceipt, error)
	SaveCommand(receipt CommandReceipt) error
	FindAttempt(taskID, attemptID, key string) (CommandReceipt, error)
	LoadRun(runID string) (domain.Run, error)
	SaveRun(run domain.Run) error
	AppendEvents(runID string, events []domain.Event) error
	ListEvents(runID, cursor string, limit int) ([]domain.Event, error)
	ListNodeExecutions(runID, cursor string, limit int) ([]domain.NodeResult, error)
	SubmitNode(result domain.NodeResult, events []domain.Event) error
	SaveCheckpoint(checkpoint domain.Checkpoint) error
	LoadCheckpoint(runID string) (domain.Checkpoint, error)
	ConsumeDecision(key string, epoch int64) error
	AcquireLease(runID, owner string, epoch, now int64) (bool, error)
	// LoadIntent 回读事务内已持久登记的调用意图，不以请求自报阶段代替权威事实。
	LoadIntent(invocationID string) (domain.CallIntent, error)
}

// Authority 是所有必须在线核验的外部权威，不可用一律失败关闭。
type Authority interface {
	// VerifyIdentity 在线校验并返回稳定服务调用方标识，凭据正文不得作为键域要素。
	VerifyIdentity(ctx context.Context, bearer, audience, action string) (string, error)
	// BindAttempt 由任务中心持久绑定原任务与尝试，未绑定不读封存内容、不调度。
	BindAttempt(ctx context.Context, spec RunSpec) error
	// ReadDefinition 按当前执行读权经 getWorkflowVersion 读取确切封存版本。
	ReadDefinition(ctx context.Context, spec RunSpec) (domain.Seal, error)
	// ReadInput 是独立 INPUT_READ 端口，不与 EXECUTION_READ 混用。
	ReadInput(ctx context.Context, spec RunSpec) error
	ReadSeal(ctx context.Context, run domain.Run, readKind string) (domain.Seal, error)
	CheckResource(ctx context.Context, intent domain.CallIntent) error
	NodeProof(ctx context.Context, intent domain.CallIntent, phase string) error
	Capabilities(ctx context.Context, revision string) ([]string, error)
	SendCallback(ctx context.Context, runID string) error
}

// SandboxRuntime 是非可信代码的统一隔离契约，默认无网络出口。
type SandboxRuntime interface {
	Ensure(ctx context.Context, attempt string) (string, error)
	InspectReady(ctx context.Context, sandbox string, languages []string) error
	Attach(ctx context.Context, sandbox string, args map[string]interface{}) (map[string]interface{}, error)
	Stop(ctx context.Context, sandbox string) error
	Reclaim(ctx context.Context, sandbox string) error
}

// Clock 由运行库数据库时间提供，不允许进程本地时间判定租约。
type Clock interface {
	DatabaseNow() int64
}

// GateLookup 是装配期门禁只读视图，候选默认关闭。
type GateLookup interface {
	AllDisabled() bool
	CanUseW3() bool
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 规范化摘要不含认证头与追踪上下文
// 运行状态只由已提交事实推进，不以猜测补齐
// 检查点对象先写，运行库元数据后提交
// 孤立对象不具恢复资格，不供下游读取
// 租约以运行库数据库时间判定，旧实例不得提交推进
// 执行纪元严格递增，迟到提交被围栏拒绝
// 未知回执显式待核对，不换键重发、不自动恢复
// 受理、调度、恢复与跨域等待分别确认读权
// 外部动作只经资源适配器逐次在线验权
// 派发授权只用于首次受理，不兑换网关凭据
// 统一信封三字段齐全，异常必须同时带码与描述
// 六位错误码前三位与 HTTP 状态一致
// 严格解码拒绝未知字段、宽松类型与超长正文
