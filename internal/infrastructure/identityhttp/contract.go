// Package identityhttp 仅承担 WORKFLOW 节点委托签发和短期网关凭据兑换的出站协议。
// 不执行工具，不提供 Worker 身份、续签、物理请求准入或自动恢复能力。
package identityhttp

import (
	"errors"
	"regexp"
	"strconv"
	"time"
)

var (
	ErrInput       = errors.New("invalid workflow identity request")
	ErrDenied      = errors.New("workflow identity request denied")
	ErrConflict    = errors.New("workflow identity command conflict")
	ErrUnavailable = errors.New("workflow identity unavailable")
	// ErrNotCurrent 同时涵盖绑定待完成和委托失效；Identity 的 409001 无法仅凭状态码区分。
	// 不据此自动重放、换键或重新签发。
	ErrNotCurrent = errors.New("workflow identity binding pending or no longer current")
)

const (
	subjectWorkflow = "WORKFLOW"
	targetMCP       = "MCP"
	// Identity 实际 WORKFLOW 签发和兑换存储均将 TTL 限制在 30 秒内。
	maxTTL = 30 * time.Second
)

var (
	identifier = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
	uuid       = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	commandKey = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)
	bearer     = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)
)

// Binding 是已持久化的精确节点调用坐标；纪元使用规范十进制字符串，避免 JSON 数值舍入。
type Binding struct {
	Task       string `json:"task_id"`
	Attempt    string `json:"attempt_id"`
	Run        string `json:"run_id"`
	Node       string `json:"node_execution_id"`
	Epoch      string `json:"execution_epoch"`
	Version    string `json:"version_id"`
	Invocation string `json:"invocation_id"`
}

// Target 必须绑定确定的 MCP 资源版本、动作及工具，不能只提供资源 ID 或动态 URL。
type Target struct {
	Kind     string `json:"kind"`
	Resource string `json:"resource_version_ref"`
	Action   string `json:"action"`
	Tool     string `json:"tool_ref"`
}

// Intent 的 Deadline 由宿主从当前任务、节点及租约约束取最早时刻，仅用于本地期限核对。
// 线规不允许客户端自报期限、受众、租户或员工身份。
type Intent struct {
	Binding  Binding
	Target   Target
	Deadline time.Time
}

// IssueRequest 的授权引用必须来自节点授权意图，不可替换为启动派发授权。
// IdempotencyKey 必须为原签发命令键，由宿主管理，而非客户端临时生成。
type IssueRequest struct {
	Intent
	AuthorizationRef string
	IdempotencyKey   string
}

// ExchangeRequest 要求宿主同时提供原委托回执及当前调用意图；二者必须完全匹配。
// 兑换使用原兑换命令键，不因上次结果未知而改变。
type ExchangeRequest struct {
	Intent
	Delegation     Delegation
	IdempotencyKey string
}

// IssueBearer 和 ExchangeBearer 由宿主逐阶段显式注入，不在客户端保存、签发或刷新。
// 类型区分只能防止误传，实际短期身份的阶段、证书及作用域由 Identity 在线核验。
type IssueBearer string
type ExchangeBearer string

// 诊断格式化只显示固定占位符，避免阶段身份在错误路径被意外打印。
// 宿主仍不得主动序列化或记录原始字符串。
func (IssueBearer) String() string      { return "[redacted]" }
func (IssueBearer) GoString() string    { return "[redacted]" }
func (ExchangeBearer) String() string   { return "[redacted]" }
func (ExchangeBearer) GoString() string { return "[redacted]" }

// Delegation 不含网关令牌；回执的原坐标、策略修订和期限必须随引用一起保留。
type Delegation struct {
	Ref      string    `json:"delegation_ref"`
	Subject  string    `json:"execution_subject"`
	Binding  Binding   `json:"binding"`
	Target   Target    `json:"target"`
	Audience string    `json:"audience"`
	Expires  time.Time `json:"expires_at"`
	Policy   string    `json:"policy_revision"`
}

// Credential 只在完整验证兑换回执后交付。令牌不得进入运行事件、提示词、日志或持久事实。
// DelegationRef 来自本次原委托，不是 Identity 兑换回包中的字段。
type Credential struct {
	ID, Type, Audience, DelegationRef string
	Expires                           time.Time
	Binding                           Binding
	Target                            Target
	token                             string
}

// AccessToken 只供后续独立的受管网关入口使用，不可用于再次认证 Identity。
func (c Credential) AccessToken() string { return c.token }

// 禁止 fmt 常用调试格式展开内存凭据。JSON 默认也不会序列化未导出的秘密字段。
func (Credential) String() string   { return "[redacted workflow credential]" }
func (Credential) GoString() string { return "[redacted workflow credential]" }

// validIDs 按 Identity 的标识线规检查长度和字符，不对引用做规范化或截断。
func validIDs(values ...string) bool {
	for _, v := range values {
		if !identifier.MatchString(v) {
			return false
		}
	}
	return true
}

// valid 拒绝旧截止、非规范纪元和缺失精确目标，不能通过补齐默认值进入签发或兑换。
func (in Intent) valid(now time.Time) bool {
	b, t := in.Binding, in.Target
	epoch, err := strconv.ParseInt(b.Epoch, 10, 64)
	return err == nil && epoch > 0 && strconv.FormatInt(epoch, 10) == b.Epoch &&
		uuid.MatchString(b.Run) && uuid.MatchString(b.Node) && uuid.MatchString(b.Version) &&
		validIDs(b.Task, b.Attempt, b.Invocation, t.Resource, t.Action, t.Tool) &&
		t.Kind == targetMCP && in.Deadline.After(now)
}

// validExpiry 既限制本地业务期限，又拒绝超过 Identity 短期存储上界的回执。
// 不因时钟偏差放大期限，部署应维持两端时钟同步。
func validExpiry(expires, deadline, now time.Time) bool {
	return expires.After(now) && !expires.After(deadline) && !expires.After(now.Add(maxTTL))
}

// matches 在兑换前再次核对原委托，不允许旧纪元、不同工具或其他受众使用同一引用。
func (d Delegation) matches(in Intent, audience string, now time.Time) bool {
	return validIDs(d.Ref, d.Policy) && d.Subject == subjectWorkflow && d.Binding == in.Binding &&
		d.Target == in.Target && d.Audience == audience && validExpiry(d.Expires, in.Deadline, now)
}
