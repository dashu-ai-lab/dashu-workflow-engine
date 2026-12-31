package workflowengine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	"dashu-ai/workflow-engine/internal/infrastructure/definitionhttp"
)

// definitionSource 把定义域快照与输入权威分开装配，不允许 Definition 代签运行输入。
type definitionSource struct {
	*definitionhttp.Client
	input func(context.Context, Dispatch) (json.RawMessage, error)
}

// NewDefinitionSource 构造可注入 ServiceDependencies.Source 的固定版本读侧。
// access 必须在线核对派发作用域、任务、尝试及绑定，返回面向 Definition 的工作负载令牌和读授权。
// input 必须按原派发绑定读回受管输入；自定义传输必须来自可信装配，默认不使用环境代理。
func NewDefinitionSource(origin string, transport http.RoundTripper,
	access func(context.Context, Dispatch) (token, grant string, err error),
	input func(context.Context, Dispatch) (json.RawMessage, error),
) (Source, error) {
	if input == nil {
		return nil, ErrInput
	}
	client, err := definitionhttp.New(origin, transport, access)
	if err != nil {
		return nil, err
	}
	return &definitionSource{Client: client, input: input}, nil
}

// WorkflowReadAuthorityConfig 只提供两个已具备远端契约的权威端口；其余依赖仍由宿主单独装配。
// 三个回调分别供应派发身份、在线版本读授权和受管输入，不从版本读凭据推导其他权限。
type WorkflowReadAuthorityConfig struct {
	Governance     WorkflowAuthorityPeer
	Definition     WorkflowAuthorityPeer
	DispatchToken  func(context.Context, Dispatch) (string, error)
	VersionAccess  func(context.Context, Dispatch) (token, grant string, err error)
	LoadBoundInput func(context.Context, Dispatch) (json.RawMessage, error)
}

// WorkflowReadAuthorities 的连接生命周期由装配方持有，不写入运行数据库。
type WorkflowReadAuthorities struct {
	Dispatch DispatchAuthority
	Source   Source
	close    func()
}

// CloseIdleConnections 供启动失败和安全停机后释放两个出站连接池。
func (a *WorkflowReadAuthorities) CloseIdleConnections() { a.close() }

// NewWorkflowReadAuthorities 组合真实协议适配器；成功只表示配置可构造，不表示远端就绪。
func NewWorkflowReadAuthorities(c WorkflowReadAuthorityConfig) (*WorkflowReadAuthorities, error) {
	if c.DispatchToken == nil || c.VersionAccess == nil || c.LoadBoundInput == nil {
		return nil, ErrInput
	}
	gov, err := newAuthorityTransport(c.Governance)
	if err != nil {
		return nil, err
	}
	def, err := newAuthorityTransport(c.Definition)
	if err != nil {
		return nil, err
	}
	dispatch, err := NewGovernanceDispatchAuthority(c.Governance.Origin, gov, c.DispatchToken)
	if err != nil {
		return nil, err
	}
	source, err := NewDefinitionSource(c.Definition.Origin, def, c.VersionAccess, c.LoadBoundInput)
	if err != nil {
		return nil, err
	}
	return &WorkflowReadAuthorities{Dispatch: dispatch, Source: source, close: func() {
		gov.base.CloseIdleConnections()
		def.base.CloseIdleConnections()
	}}, nil
}

// WorkflowDebugReadConfig 是 W1 纯值 DEBUG 的三权威装配；正式或带材料输入不会在这里降级。
// INPUT_READ 凭据来源必须独立配置，不能从派发、版本读取或静态允许规则取得。
// 本结构不代替节点、计量、成果等生产依赖，也不代表 Engine 可以就绪。
type WorkflowDebugReadConfig struct {
	Governance, Definition, InputPeer WorkflowAuthorityPeer
	DispatchToken, InputToken         func(context.Context, Dispatch) (string, error)
	VersionAccess                     func(context.Context, Dispatch) (token, grant string, err error)
}

// NewWorkflowDebugReadAuthorities 将 INPUT_READ 接入实际 Source；不要求调用方手动转接回调。
// 三条链路固定独立目标及叶证书。失败或停机时统一关闭其连接池。
func NewWorkflowDebugReadAuthorities(c WorkflowDebugReadConfig) (*WorkflowReadAuthorities, error) {
	if !separateDebugReadPeers(c.Governance, c.Definition, c.InputPeer) {
		return nil, ErrInput
	}
	input, err := NewWorkflowDebugInputAuthority(c.InputPeer, c.InputToken)
	if err != nil {
		return nil, err
	}
	readers, err := NewWorkflowReadAuthorities(WorkflowReadAuthorityConfig{
		Governance: c.Governance, Definition: c.Definition, DispatchToken: c.DispatchToken,
		VersionAccess: c.VersionAccess, LoadBoundInput: input.LoadBoundInput,
	})
	if err != nil {
		input.CloseIdleConnections()
		return nil, err
	}
	closeReaders := readers.close
	readers.close = func() { input.CloseIdleConnections(); closeReaders() }
	return readers, nil
}

// 规范化主机名和 HTTPS 默认端口，避免大小写、根域末尾点或省略端口绕过同源检查。
// 证书摘要比较叶证书本身，不依赖各阶段配置的命名或证书文件名。
func separateDebugReadPeers(peers ...WorkflowAuthorityPeer) bool {
	origins, leaves := map[string]bool{}, map[[sha256.Size]byte]bool{}
	for _, peer := range peers {
		u, err := url.Parse(peer.Origin)
		if err != nil || u.Hostname() == "" || len(peer.ClientCert.Certificate) == 0 {
			return false
		}
		port := u.Port()
		if port == "" {
			port = "443"
		}
		origin := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".") + ":" + port
		leaf := sha256.Sum256(peer.ClientCert.Certificate[0])
		if origins[origin] || leaves[leaf] {
			return false
		}
		origins[origin], leaves[leaf] = true, true
	}
	return true
}

// LoadInput 原样保留派发坐标，避免将版本读权限扩大为读取运行数据的权限。
func (s *definitionSource) LoadInput(ctx context.Context, d Dispatch) (json.RawMessage, error) {
	return s.input(ctx, d)
}
