// Package application 持有工作流执行用例和出站端口，不直接连接数据库或厂商端点。
//
// 运行以任务尝试而非员工会话为入口。调用方必须先由治理域确定访问范围，
// 并为这次尝试绑定不可变的 Definition 版本及双摘要。内核不能选择最新版本，
// 也不能把持有一个运行 ID 当作读取输出或发起取消的授权依据。
//
// 与身份域分离的好处是版本兼容和授权可以各自验证：版本固定只保证代码路径稳定，
// 不承诺资源权限仍然有效。授权端口在接纳和真实调用前都需要重新判断，
// 传递的启动引用和节点调用标识不能互换，也不能作为厂商访问凭据。
//
// 这里的内存验证器不保留跨进程状态；生产持久执行用例通过独立接口逐批迁入。
package application

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"dashu-ai/workflow-engine/internal/domain"
)

var (
	ErrDefinition            = domain.ErrDefinition
	ErrSnapshot              = domain.ErrSnapshot
	ErrInput                 = domain.ErrInput
	ErrPermission            = errors.New("未获得工作流执行权限")
	ErrConflict              = errors.New("运行状态或幂等请求冲突")
	ErrIdempotency           = errors.New("原幂等键已绑定不同请求")
	ErrNotFound              = errors.New("运行不存在")
	ErrCapacity              = errors.New("本地运行仓已达上限")
	ErrNotSent               = errors.New("受管入口已确认请求未发出")
	ErrUnknown               = errors.New("外部调用结果待核对")
	ErrPaused                = errors.New("运行已持久暂停")
	ErrAuthorityUnavailable  = errors.New("授权权威不可用")
	ErrDependencyUnavailable = errors.New("运行依赖不可用")
	ErrVersionMissing        = errors.New("确切版本不存在")
	// ErrStoreUnavailable 隐藏驱动细节，供适配器和宿主共享相同错误语义。
	ErrStoreUnavailable = errors.New("运行存储不可用")
)

// CommandAuthorizationError 将权威拒绝和依赖故障分开，不把远程响应原文带出用例边界。
func CommandAuthorizationError(err error) error {
	switch {
	case errors.Is(err, ErrPermission):
		return ErrPermission
	case errors.Is(err, ErrNotFound):
		return ErrNotFound
	case errors.Is(err, ErrConflict):
		return ErrConflict
	default:
		return ErrAuthorityUnavailable
	}
}

// Binding 标识定义服务中固定的版本，两个摘要都必须与原快照相符。
type Binding = domain.Binding

// Dispatch 由受信调用方构建。启动授权只能派发，不能用于调用工具。
type Dispatch struct {
	TenantID       string
	EnvironmentRef string
	TaskID         string
	AttemptID      string
	GrantRef       string
	InputRef       string
	ReleaseRef     string
	BudgetRef      string
	Purpose        string
	Deadline       time.Time
	Binding        Binding
}

// Source 返回权威版本及锁定输入；实现必须按派发作用域校验引用和用途。
type Source interface {
	LoadVersion(context.Context, Dispatch) (Version, error)
	LoadInput(context.Context, Dispatch) (json.RawMessage, error)
}

// Version 的定义与清单分开存储和计算摘要，布局不属于运行快照。
type Version = domain.Version

// Guard 负责在线查验启动授权和本次节点调用，失败时不允许降级。
type Guard interface {
	AuthorizeDispatch(context.Context, Dispatch) error
	AuthorizeCall(context.Context, Call) error
}

// MCP 由受管适配器实现，不把 URL、供应商密钥或员工会话交给内核。
type MCP interface {
	Invoke(context.Context, Call) (json.RawMessage, error)
}

// NodeProofRequest 是治理侧的事实查证坐标，作用域必须来自已验证的调用上下文。
// 阶段只限制可读的调用意图，不代表 Identity 已签发凭据或网关已准入。
type NodeProofRequest struct {
	RunCoordinate
	Phase, TaskID, AttemptID, VersionID, NodeExecutionID string
	InvocationID, AuthorizationRef, ResourceVersionRef   string
	Action, ToolRef                                      string
}

// NodeProof 仅在 CheckedAt 时点有效，不保存访问令牌或正向许可。
type NodeProof struct {
	NodeProofRequest
	ExecutionSubjectRef string
	CheckedAt           time.Time
}

// InvocationIntent 保存经受管入口解析的动作及摘要，不含业务正文或访问凭据。
// 意图必须先于物理请求提交；结果未知时仍使用原调用 ID 和幂等键查证。
type InvocationIntent struct {
	InvocationID, AuthorizationRef, ResourceVersionRef string
	Action, ToolRef, RequestDigest, IdempotencyKey     string
}

// Call 在进入受管入口前拥有确定的调用引用，适配器只能以该引用调用或对账。
type Call struct {
	Dispatch       Dispatch
	RunID          string
	NodeID         string
	InvocationID   string
	ExecutionEpoch uint64
	Dependency     Dependency
	Input          json.RawMessage
	InputDigest    string
}

// ResourceRef 固定资源版本及动作；任何动态选择都应在封版前完成。
type ResourceRef = domain.ResourceRef

// Dependency 是本期 MCP 调用需要的最小封存清单项。
type Dependency = domain.Dependency

// State 不等同于 Governance 根任务的业务状态。
type State string

const (
	Queued           State = "QUEUED"
	Running          State = "RUNNING"
	Waiting          State = "WAITING"
	Cancelling       State = "CANCELLING"
	Cancelled        State = "CANCELLED"
	Succeeded        State = "SUCCEEDED"
	Failed           State = "FAILED"
	RecoveryRequired State = "RECOVERY_REQUIRED"
)

// Run 只暴露进程内查询快照，输出副本不会泄漏可修改的内部数据。
type Run struct {
	ID       string          `json:"run_id"`
	State    State           `json:"state"`
	Epoch    uint64          `json:"execution_epoch,string"`
	EventSeq uint64          `json:"event_seq,string"`
	Output   json.RawMessage `json:"output,omitempty"`
}

// Event 不记录输入、输出、令牌或异常原文；序号只在本运行内单调递增。
type Event struct {
	Seq          uint64    `json:"event_seq,string"`
	State        string    `json:"state"`
	NodeID       string    `json:"node_id,omitempty"`
	InvocationID string    `json:"invocation_id,omitempty"`
	At           time.Time `json:"occurred_at"`
}
