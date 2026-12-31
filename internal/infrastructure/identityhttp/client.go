package identityhttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	issuePath    = "/internal/v1/identity/runtime-delegations"
	exchangePath = "/internal/v1/identity/gateway-token-exchanges"
	maxBody      = 16 << 10
)

// Client 持有独立 Identity 出站传输及部署批准的网关受众。
// 不接受调用者动态选取源站或自定义传输器；两个阶段不共享或缓存 Bearer。
type Client struct {
	origin   string
	audience string
	client   *http.Client
}

// New 只接受固定 HTTPS 源、独立信任根和客户端证书；不继承系统根、代理或默认传输器。
// TLS 服务名由配置源确定，且任何重定向均不会携带身份访问第二个地址。
func New(origin string, roots *x509.CertPool, cert tls.Certificate, audience string) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery ||
		strings.ContainsAny(origin, "%#") || roots == nil ||
		len(cert.Certificate) == 0 || cert.PrivateKey == nil || !validIDs(audience) {
		return nil, ErrInput
	}
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	transport := &http.Transport{
		DialContext: dialer.DialContext, TLSHandshakeTimeout: 3 * time.Second,
		ResponseHeaderTimeout: 4 * time.Second, MaxResponseHeaderBytes: 32 << 10,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13, ServerName: u.Hostname(), RootCAs: roots.Clone(),
			Certificates: []tls.Certificate{cert},
		},
		// 保持命令只发送一次：不复用连接，避免 Go 对带幂等键请求的传输层透明重试。
		// 不协商 HTTP/2，避免复用流的隐式重放；由宿主决定结果未知后的原键查证。
		DisableKeepAlives: true, DisableCompression: true,
		TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
	}
	return &Client{origin: "https://" + u.Host, audience: audience, client: &http.Client{
		Transport: transport, Timeout: 6 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// CloseIdleConnections 与其他权威的连接生命周期独立，供宿主统一关闭。
func (c *Client) CloseIdleConnections() {
	if c != nil && c.client != nil {
		c.client.CloseIdleConnections()
	}
}

// issueWire 和 exchangeWire 按实际 Identity 路由投影允许字段；不透传 Intent 的本地约束。
type issueWire struct {
	Subject       string  `json:"execution_subject"`
	Binding       Binding `json:"binding"`
	Target        Target  `json:"target"`
	Authorization string  `json:"authorization_ref"`
}

type exchangeWire struct {
	Subject    string  `json:"execution_subject"`
	Binding    Binding `json:"binding"`
	Target     Target  `json:"target"`
	Delegation string  `json:"delegation_ref"`
	Mode       string  `json:"mode"`
}

// Issue 只在明确绑定本次调用、受众及期限的签发成功回包后交付原委托。
// 拒绝或依赖故障返回空回执，不将未知结果解释为未签发。
func (c *Client) Issue(ctx context.Context, in IssueRequest, token IssueBearer) (Delegation, error) {
	if !in.Intent.valid(time.Now()) || !validIDs(in.AuthorizationRef) ||
		!commandKey.MatchString(in.IdempotencyKey) {
		return Delegation{}, ErrInput
	}
	if c == nil || c.client == nil {
		return Delegation{}, ErrUnavailable
	}
	ctx, cancel := context.WithDeadline(ctx, in.Deadline)
	defer cancel()
	wire := issueWire{subjectWorkflow, in.Binding, in.Target, in.AuthorizationRef}
	raw, err := c.post(ctx, issuePath, in.IdempotencyKey, string(token), wire)
	if err != nil {
		return Delegation{}, err
	}
	var out Delegation
	if !decodeReceipt(raw, &out, "delegation_ref", "execution_subject", "binding", "target",
		"audience", "expires_at", "policy_revision") || !out.matches(in.Intent, c.audience, time.Now()) ||
		ctx.Err() != nil {
		return Delegation{}, ErrUnavailable
	}
	return out, nil
}

// Exchange 仅允许首次兑换模式。原委托不匹配或过期时不调用 Identity；远端仍独立验权。
// 不将 Issue 身份当作网关令牌，不延长原委托或本地业务期限。
func (c *Client) Exchange(ctx context.Context, in ExchangeRequest, token ExchangeBearer) (Credential, error) {
	now := time.Now()
	if !in.Intent.valid(now) || !commandKey.MatchString(in.IdempotencyKey) {
		return Credential{}, ErrInput
	}
	if c == nil || c.client == nil {
		return Credential{}, ErrUnavailable
	}
	if !in.Delegation.matches(in.Intent, c.audience, now) {
		return Credential{}, ErrNotCurrent
	}
	ctx, cancel := context.WithDeadline(ctx, in.Delegation.Expires)
	defer cancel()
	wire := exchangeWire{subjectWorkflow, in.Binding, in.Target, in.Delegation.Ref, "EXCHANGE"}
	raw, err := c.post(ctx, exchangePath, in.IdempotencyKey, string(token), wire)
	if err != nil {
		return Credential{}, err
	}
	return readCredential(ctx, raw, in, c.audience)
}

// post 不回传带 URL、令牌、正文或底层 TLS 诊断的错误；只保留固定错误分类。
// 每次仅发一次 POST，原键原样进入唯一 Idempotency-Key 头；不透传身份转发头。
func (c *Client) post(ctx context.Context, path, key, token string, wire any) (json.RawMessage, error) {
	if len(token) > 8192 || !bearer.MatchString(token) || ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	body, err := json.Marshal(wire)
	if err != nil || len(body) > maxBody {
		return nil, ErrInput
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.origin+path, bytes.NewReader(body))
	if err != nil {
		return nil, ErrUnavailable
	}
	// 禁止为传输层创建可重放正文，即使请求具有原幂等键。
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", key)
	res, err := c.client.Do(req)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer res.Body.Close()
	return readReply(ctx, res)
}
