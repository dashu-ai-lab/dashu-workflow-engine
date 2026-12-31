package workflowengine

import (
	"context"
	"encoding/json"
	"strconv"
	"sync/atomic"
	"time"

	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/infrastructure/identityhttp"
)

// WorkflowMCPAuthorityConfig 只装配已具备真实协议的 Identity 阶段。
// 目录解析、短期服务身份与 Higress 回执端必须由可信部署实现；不提供免验权或厂商直连回退。
type WorkflowMCPAuthorityConfig struct {
	IssuePeer, ExchangePeer WorkflowAuthorityPeer
	Audience                string
	Resolve                 func(context.Context, Dispatch, application.MCPBinding) (
		application.MCPResolution, error)
	IssueToken    func(context.Context, application.MCPBinding) (string, error)
	ExchangeToken func(context.Context, application.MCPBinding) (string, error)
	Gateway       WorkflowMCPGateway
}

// WorkflowMCPGateway 仅允许已获准的受管网关适配器实现。
// 实现必须在线核验准确委托、资源动作及预算，查验原回执和正文，而非把 HTTP 成功视为可信证明。
type WorkflowMCPGateway interface {
	InvokeReadOnly(context.Context, application.MCPBinding, identityhttp.Credential,
		json.RawMessage) (application.MCPReceipt, error)
}

// WorkflowMCPAuthority 使用固定源 Identity 客户端和独立阶段凭据；不注册默认宿主或更新能力目录。
type WorkflowMCPAuthority struct {
	config          WorkflowMCPAuthorityConfig
	issue, exchange *identityhttp.Client
}

// NewWorkflowMCPAuthority 仅组装端口，构造成功不表示市场、网关、身份或成果已就绪。
func NewWorkflowMCPAuthority(c WorkflowMCPAuthorityConfig) (*WorkflowMCPAuthority, error) {
	if c.Resolve == nil || c.IssueToken == nil || c.ExchangeToken == nil || c.Gateway == nil {
		return nil, ErrPermission
	}
	issue, err := identityhttp.New(c.IssuePeer.Origin, c.IssuePeer.Roots, c.IssuePeer.ClientCert, c.Audience)
	if err != nil {
		return nil, ErrInput
	}
	exchange, err := identityhttp.New(c.ExchangePeer.Origin, c.ExchangePeer.Roots,
		c.ExchangePeer.ClientCert, c.Audience)
	if err != nil {
		issue.CloseIdleConnections()
		return nil, ErrInput
	}
	return &WorkflowMCPAuthority{config: c, issue: issue, exchange: exchange}, nil
}

func (a *WorkflowMCPAuthority) CloseIdleConnections() {
	a.issue.CloseIdleConnections()
	a.exchange.CloseIdleConnections()
}

func (a *WorkflowMCPAuthority) Resolve(ctx context.Context, d Dispatch, b application.MCPBinding,
) (application.MCPResolution, error) {
	return a.config.Resolve(ctx, d, b)
}

// identityIntent 只投影原调用绑定，运行持有者、租户和环境由实际阶段身份认证决定。
// 签发和兑换共享调用 ID，但命令键按阶段隔离，由已持久化的原键稳定派生。
func identityIntent(b application.MCPBinding) identityhttp.Intent {
	return identityhttp.Intent{Binding: identityhttp.Binding{Task: b.TaskID, Attempt: b.AttemptID,
		Run: b.Owner.RunID, Node: b.NodeExecutionID, Epoch: strconv.FormatInt(b.Owner.Epoch, 10),
		Version: b.VersionID, Invocation: b.Intent.InvocationID},
		Target: identityhttp.Target{Kind: "MCP", Resource: b.Intent.ResourceVersionRef,
			Action: b.Intent.Action, Tool: b.Intent.ToolRef}, Deadline: b.Deadline}
}

// Authorize 必须由已提交原意图的应用端调用，阶段令牌只在本次调用内交给 Identity。
// 签发失败或兑换异常不切换原键，不从 Worker、启动授权或员工会话补充权限。
func (a *WorkflowMCPAuthority) Authorize(ctx context.Context, b application.MCPBinding,
) (application.AuthorizedMCP, error) {
	intent := identityIntent(b)
	issue, err := a.config.IssueToken(ctx, b)
	if err != nil {
		return nil, ErrPermission
	}
	delegate, err := a.issue.Issue(ctx, identityhttp.IssueRequest{Intent: intent,
		AuthorizationRef: b.Intent.AuthorizationRef, IdempotencyKey: b.Intent.IdempotencyKey + "-issue"},
		identityhttp.IssueBearer(issue))
	if err != nil {
		return nil, ErrPermission
	}
	exchange, err := a.config.ExchangeToken(ctx, b)
	if err != nil || exchange == issue {
		return nil, ErrPermission
	}
	credential, err := a.exchange.Exchange(ctx, identityhttp.ExchangeRequest{Intent: intent,
		Delegation: delegate, IdempotencyKey: b.Intent.IdempotencyKey + "-exchange"},
		identityhttp.ExchangeBearer(exchange))
	if err != nil {
		return nil, ErrPermission
	}
	return &authorizedWorkflowMCP{binding: b, credential: credential, gateway: a.config.Gateway}, nil
}

// authorizedWorkflowMCP 只持有内存临时凭据。即使调用者误用发送器，也不能重复向网关发送。
// 最终准入仍由网关执行，临时凭据有效期不代表当前权限仍有效。
type authorizedWorkflowMCP struct {
	binding    application.MCPBinding
	credential identityhttp.Credential
	gateway    WorkflowMCPGateway
	used       atomic.Bool
}

func (a *authorizedWorkflowMCP) Invoke(ctx context.Context, b application.MCPBinding,
	raw json.RawMessage,
) (application.MCPReceipt, error) {
	if !a.used.CompareAndSwap(false, true) || b != a.binding || ctx.Err() != nil ||
		!matches(raw, b.Intent.RequestDigest) || !a.credential.Expires.After(time.Now()) ||
		a.credential.AccessToken() == "" {
		return application.MCPReceipt{}, ErrUnknown
	}
	ctx, cancel := context.WithDeadline(ctx, a.credential.Expires)
	defer cancel()
	return a.gateway.InvokeReadOnly(ctx, b, a.credential, raw)
}

var _ application.ManagedMCP = (*WorkflowMCPAuthority)(nil)
var _ application.AuthorizedMCP = (*authorizedWorkflowMCP)(nil)
