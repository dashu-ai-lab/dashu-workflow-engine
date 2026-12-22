package workflowengine

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"kaiwu-ai/workflow-engine/internal/infrastructure/governancehttp"
)

// NewGovernanceDispatchAuthority 为宿主提供启动授权出站端口。
// 装配方必须供应经过认证的双向 TLS 传输及限定派发作用域的短期工作负载凭据。
// 此构造器不提供缺省允许分支，也不能用于工作流节点的授权。
func NewGovernanceDispatchAuthority(origin string, transport http.RoundTripper,
	token func(context.Context, Dispatch) (string, error),
) (DispatchAuthority, error) {
	return governancehttp.NewDispatch(origin, transport, token)
}

// WorkflowDebugInputAuthority 持有输入读取端口和它专用的连接池。
// 宿主可将 LoadBoundInput 传给 WorkflowReadAuthorityConfig，并在停机时关闭池。
type WorkflowDebugInputAuthority struct {
	client *governancehttp.DebugInputClient
	close  func()
}

// NewWorkflowDebugInputAuthority 只装配输入读取客户端，不制造短期凭据或替代策略权威。
func NewWorkflowDebugInputAuthority(peer WorkflowAuthorityPeer,
	token func(context.Context, Dispatch) (string, error)) (*WorkflowDebugInputAuthority, error) {
	transport, err := newAuthorityTransport(peer)
	if err != nil {
		return nil, err
	}
	client, err := governancehttp.NewDebugInput(peer.Origin, transport, token)
	if err != nil {
		return nil, err
	}
	return &WorkflowDebugInputAuthority{client: client, close: transport.base.CloseIdleConnections}, nil
}

// LoadBoundInput 将原坐标交给输入权威，不以 Definition 快照或本地变量合成输入。
func (a *WorkflowDebugInputAuthority) LoadBoundInput(ctx context.Context, d Dispatch) (json.RawMessage, error) {
	return a.client.LoadBoundInput(ctx, d)
}

// CloseIdleConnections 释放独立池，不中断其他权威在途请求。
func (a *WorkflowDebugInputAuthority) CloseIdleConnections() { a.close() }

// WorkflowAuthorityPeer 由部署层显式提供目标与专用双向 TLS 材料。
// 每个权威独立设置；不得用系统根、匿名连接或通用环境代理代替。
type WorkflowAuthorityPeer struct {
	Origin     string
	Roots      *x509.CertPool
	ClientCert tls.Certificate
}

// authorityTransport 在出站边界再次核对目标，防止带证书的传输被复用到其他源。
type authorityTransport struct {
	origin string
	base   *http.Transport
}

func newAuthorityTransport(p WorkflowAuthorityPeer) (*authorityTransport, error) {
	u, err := url.Parse(p.Origin)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery ||
		strings.ContainsAny(p.Origin, "%#") || p.Roots == nil ||
		len(p.ClientCert.Certificate) == 0 || p.ClientCert.PrivateKey == nil {
		return nil, ErrInput
	}
	// 专用连接池不继承代理或系统根，证书选择由本权威的部署材料确定。
	dialer := &net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}
	return &authorityTransport{origin: u.Host, base: &http.Transport{
		DialContext: dialer.DialContext, TLSHandshakeTimeout: 3 * time.Second,
		ResponseHeaderTimeout: 4 * time.Second, MaxResponseHeaderBytes: 32 << 10,
		MaxIdleConns: 4, MaxIdleConnsPerHost: 4, IdleConnTimeout: 30 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13, ServerName: u.Hostname(), RootCAs: p.Roots.Clone(),
			Certificates: []tls.Certificate{p.ClientCert},
		},
	}}, nil
}

func (t *authorityTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r == nil || r.URL == nil || r.URL.Scheme != "https" || r.URL.Host != t.origin ||
		r.URL.User != nil || r.URL.Opaque != "" || (r.Host != "" && r.Host != t.origin) {
		if r != nil && r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, ErrInput
	}
	return t.base.RoundTrip(r)
}
