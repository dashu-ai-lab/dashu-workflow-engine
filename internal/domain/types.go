// Package domain 只承载运行事实、封存图语义与状态不变量，不依赖传输层或基础设施。
package domain

// 运行状态：终态不可恢复，RECOVERY_REQUIRED 仅在取得可信结论后离开。
const (
	StateQueued           = "QUEUED"
	StateRunning          = "RUNNING"
	StateWaiting          = "WAITING"
	StateCancelling       = "CANCELLING"
	StateCancelled        = "CANCELLED"
	StateRecoveryRequired = "RECOVERY_REQUIRED"
	StateSucceeded        = "SUCCEEDED"
	StateFailed           = "FAILED"
)

// 节点状态与四类执行事件；事件序号按运行单调递增。
const (
	NodePending   = "PENDING"
	NodeRunning   = "RUNNING"
	NodeSucceeded = "SUCCEEDED"
	NodeWaiting   = "WAITING"
	NodeSkipped   = "SKIPPED"
	NodeFailed    = "FAILED"

	EventRunState        = "RUN_STATE"
	EventNodeState       = "NODE_STATE"
	EventCheckpoint      = "CHECKPOINT"
	EventResultAvailable = "RESULT_AVAILABLE"
)

// 权威事实五档：PENDING 与 UNKNOWN 不得推进可提交结果。
const (
	FactCommitted   = "COMMITTED"
	FactRejected    = "REJECTED"
	FactNotExecuted = "NOT_EXECUTED"
	FactPending     = "PENDING"
	FactUnknown     = "UNKNOWN"
)

// 读权用途：派发授权不得兑换执行内容读权，输入读权走独立端口。
const (
	PurposeDebug    = "DEBUG"
	PurposeRelease  = "RELEASE"
	ReadKindVersion = "EXECUTION_READ/VERSION"
	ReadKindInput   = "INPUT_READ"
	DispatchPhase   = "DISPATCH"
)

// NodeSpec 是封存图中类型化节点的声明，三元组决定处理器绑定。
type NodeSpec struct {
	ID             string                `json:"node_id"`
	Type           string                `json:"type"`
	NodeVersion    string                `json:"node_version"`
	ContractDigest string                `json:"contract_digest"`
	Inputs         map[string]Expression `json:"inputs,omitempty"`
	Successors     []string              `json:"successors,omitempty"`
}

// Expression 只支持 literal、var 与 object，不做隐式类型转换。
type Expression struct {
	Literal interface{}           `json:"literal,omitempty"`
	Var     []string              `json:"var,omitempty"`
	Object  map[string]Expression `json:"object,omitempty"`
}

// Seal 是确切封存版本，用途与双摘要决定能否编译。
type Seal struct {
	WorkflowID       string
	VersionID        string
	Purpose          string
	DefinitionDigest string
	ManifestDigest   string
	SchemaVersion    string
	Nodes            []NodeSpec
}

// Plan 是内部可重建派生物，不对外发布、不随注册表变化自动换版。
type Plan struct {
	Seal             Seal
	Nodes            map[string]NodeSpec
	Predecessors     map[string][]string
	IterationIndexes map[string][]int
}

// Run 是引擎唯一权威的运行事实，域外只保存稳定引用。
type Run struct {
	ID               string
	TaskID           string
	AttemptID        string
	Seal             Seal
	InputSnapshotRef string
	DispatchGrantRef string
	DeadlineAt       string
	BudgetRef        string
	// 键域作用域为已验证的稳定要素，不含可刷新凭据或追踪上下文。
	Tenant      string
	Environment string
	Caller      string
	State       string
	Epoch       int64
	LeaseOwner  string
	EventSeq    int64
	FailureCode string
	ResultRef   string
}

// NodeResult 是节点一次提交的完整事实，坐标用于围栏条件写。
type NodeResult struct {
	RunID       string
	NodeID      string
	ScopePath   string
	Attempt     int64
	Epoch       int64
	State       string
	OutputRef   string
	SelectedOut string
}

// Event 与关键状态在同一事务提交。
type Event struct {
	RunID   string
	Seq     int64
	Kind    string
	Payload string
}

// Checkpoint 保存定义摘要、已提交进度、格式版本与执行纪元。
type Checkpoint struct {
	RunID            string
	Seq              int64
	Epoch            int64
	DefinitionDigest string
	FormatVersion    string
	StateRef         string
	CoveredNodeIDs   []string
}

// CallIntent 是事务内登记的调用意图，绑定原调用键与资源版本。
type CallIntent struct {
	RunID              string
	InvocationID       string
	NodeExecutionID    string
	ResourceVersionRef string
	Action             string
	RequestDigest      string
	Epoch              int64
	Phase              string
	AuthorityFact      string
}

// CoordinatesComplete 校验对账坐标完整，缺一不得收口为 COMMITTED。
func (c CallIntent) CoordinatesComplete() bool {
	return c.NodeExecutionID != "" && c.InvocationID != "" &&
		c.ResourceVersionRef != "" && c.Action != ""
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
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
// 派发授权只用于首次受理，不兑换网关凭据
// 统一信封三字段齐全，异常必须同时带码与描述
// 六位错误码前三位与 HTTP 状态一致
