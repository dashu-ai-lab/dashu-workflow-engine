package workflowengine

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"dashu-ai/workflow-engine/internal/adapter/httpwire"
)

// 测试证书仅用于回环握手，不替代部署方的工作负载身份。
func workflowTestPeer(t *testing.T, serial int64, handler http.Handler) WorkflowAuthorityPeer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(serial),
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	clients := x509.NewCertPool()
	clients.AddCert(leaf)
	s := httptest.NewUnstartedServer(handler)
	s.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clients,
	}
	s.StartTLS()
	t.Cleanup(s.Close)
	roots := x509.NewCertPool()
	roots.AddCert(s.Certificate())
	return WorkflowAuthorityPeer{Origin: s.URL, Roots: roots,
		ClientCert: tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}}
}

func TestWorkflowReadAuthoritiesMTLS(t *testing.T) {
	d := Dispatch{Purpose: "DEBUG", InputRef: "bound-input"}
	d.Binding.WorkflowID = "61860d78-ac40-4824-a0fb-be9929deb18c"
	d.Binding.VersionID = "71860d78-ac40-4824-a0fb-be9929deb18c"
	d.Binding.DefinitionDigest = "sha256:" + strings.Repeat("a", 64)
	d.Binding.ManifestDigest = "sha256:" + strings.Repeat("b", 64)
	gov := workflowTestPeer(t, 1, authorityFixture(t, http.MethodPost,
		"/internal/v1/workflow-runtime-authorizations", "dispatch", ""))
	defPath := "/internal/v1/workflow-definitions/" + d.Binding.WorkflowID + "/versions/" + d.Binding.VersionID
	def := workflowTestPeer(t, 2, authorityFixture(t, http.MethodGet, defPath, "version", "version-grant"))
	cfg := WorkflowReadAuthorityConfig{Governance: gov, Definition: def,
		DispatchToken: func(context.Context, Dispatch) (string, error) { return "dispatch", nil },
		VersionAccess: func(context.Context, Dispatch) (string, string, error) {
			return "version", "version-grant", nil
		},
		LoadBoundInput: func(_ context.Context, got Dispatch) (json.RawMessage, error) {
			if got.InputRef != d.InputRef {
				return nil, ErrInput
			}
			return json.RawMessage(`{"n":9007199254740993}`), nil
		}}
	for _, tc := range []struct {
		name       string
		mutate     func(*WorkflowReadAuthorityConfig)
		configErr  bool
		versionErr error
	}{
		{"分权传输与独立输入", func(*WorkflowReadAuthorityConfig) {}, false, ErrPermission},
		{"定义端拒绝治理客户端证书", func(c *WorkflowReadAuthorityConfig) {
			c.Definition.ClientCert = c.Governance.ClientCert
		}, false, ErrAuthorityUnavailable},
		{"定义端缺可信根", func(c *WorkflowReadAuthorityConfig) { c.Definition.Roots = nil }, true, nil},
		{"定义端根不可信", func(c *WorkflowReadAuthorityConfig) {
			c.Definition.Roots = x509.NewCertPool()
		}, false, ErrAuthorityUnavailable},
		{"缺少独立输入端口", func(c *WorkflowReadAuthorityConfig) { c.LoadBoundInput = nil }, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cfg
			tc.mutate(&c)
			adapters, err := NewWorkflowReadAuthorities(c)
			if tc.configErr {
				if adapters != nil || !errors.Is(err, ErrInput) {
					t.Fatalf("装配应拒绝：%v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer adapters.CloseIdleConnections()
			checkReadAuthorityFixture(t, adapters, d, tc.versionErr)
		})
	}
}

func TestWorkflowDebugInputAuthorityMTLS(t *testing.T) {
	d := Dispatch{Purpose: "DEBUG", TenantID: "tenant", EnvironmentRef: "test",
		TaskID: "task", AttemptID: "attempt", InputRef: "snapshot", GrantRef: "not-for-input"}
	d.Binding.WorkflowID, d.Binding.VersionID = "workflow", "version"
	const ok = `{"code":0,"message":"success","data":{"phase":"INPUT_READ",` +
		`"task_id":"task","attempt_id":"attempt","input_snapshot_ref":"snapshot",` +
		`"workflow_id":"workflow","version_id":"version","input_values":{"n":9007199254740993}}}`
	for _, tc := range []struct {
		name, response string
		status         int
		want           error
	}{
		{"精确保留输入", ok, 200, nil},
		{"错误快照", strings.Replace(ok, "snapshot", "another", 1), 200, ErrAuthorityUnavailable},
		{"重复字段", strings.Replace(ok, `"code":0`, `"code":0,"code":0`, 1), 200, ErrAuthorityUnavailable},
		{"缺少输入", strings.Replace(ok, `,"input_values":{"n":9007199254740993}`, "", 1),
			200, ErrAuthorityUnavailable},
		{"超长响应", strings.Repeat(" ", (1<<20)+(4<<10)+1), 200, ErrAuthorityUnavailable},
		{"治理撤权", `{"code":403001}`, 403, ErrPermission},
		{"禁止重定向", "", 307, ErrAuthorityUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := workflowTestPeer(t, 4, debugInputFixture(t, tc.status, tc.response))
			token := func(_ context.Context, original Dispatch) (string, error) {
				if original.GrantRef != "" || original.TenantID != d.TenantID ||
					original.EnvironmentRef != d.EnvironmentRef {
					return "", ErrPermission
				}
				return "input-token", nil
			}
			input, err := NewWorkflowDebugInputAuthority(peer, token)
			if err != nil {
				t.Fatal(err)
			}
			defer input.CloseIdleConnections()
			got, err := input.LoadBoundInput(t.Context(), d)
			if !errors.Is(err, tc.want) || (err == nil && string(got) != `{"n":9007199254740993}`) ||
				(err != nil && got != nil) {
				t.Fatalf("输入读取结果不符：%v", err)
			}
			release := d
			release.Purpose = "RELEASE"
			got, err = input.LoadBoundInput(t.Context(), release)
			if got != nil || !errors.Is(err, ErrPermission) {
				t.Fatal("正式输入不能使用 DEBUG 权威")
			}
		})
	}
}

func debugInputFixture(t *testing.T, status int, response string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const path = "/internal/v1/workflow-debug-inputs/read"
		if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || len(r.TLS.VerifiedChains) == 0 ||
			r.URL.Path != path || r.Method != http.MethodPost ||
			r.Header.Get("Authorization") != "Bearer input-token" ||
			r.Header.Get("Idempotency-Key") != "" || r.Header.Get("X-Task-Delegation") != "" {
			t.Error("输入请求未使用专用协议")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		const want = `{"phase":"INPUT_READ","task_id":"task","attempt_id":"attempt",` +
			`"input_snapshot_ref":"snapshot","workflow_id":"workflow","version_id":"version"}`
		raw, err := io.ReadAll(r.Body)
		if err != nil || string(raw) != want {
			t.Error("输入请求携带范围、启动授权或错误坐标")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if status == http.StatusTemporaryRedirect {
			w.Header().Set("Location", "/must-not-follow")
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, response)
	})
}

func TestAuthorityTransportRejectsOtherOrigins(t *testing.T) {
	peer := workflowTestPeer(t, 3, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("目标不符的请求不应发到远端")
	}))
	transport, err := newAuthorityTransport(peer)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.base.CloseIdleConnections()
	for _, tc := range []struct{ name, target, host string }{
		{"拒绝不同源", "https://other.invalid/", ""},
		{"拒绝明文", strings.Replace(peer.Origin, "https://", "http://", 1), ""},
		{"拒绝覆盖 Host", peer.Origin, "other.invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.target, nil)
			if tc.host != "" {
				req.Host = tc.host
			}
			if res, err := transport.RoundTrip(req); res != nil || !errors.Is(err, ErrInput) {
				t.Fatalf("目标错误未在出站前拒绝：%v", err)
			}
		})
	}
}

func authorityFixture(t *testing.T, method, path, token, grant string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method || r.URL.Path != path || r.Header.Get("Authorization") != "Bearer "+token ||
			r.Header.Get("X-Workflow-Dispatch-Grant") != grant || r.TLS.Version != tls.VersionTLS13 ||
			len(r.TLS.VerifiedChains) == 0 {
			t.Error("请求偏离固定源站协议或双向 TLS 边界")
		}
		w.WriteHeader(http.StatusForbidden)
	})
}

func checkReadAuthorityFixture(t *testing.T, a *WorkflowReadAuthorities, d Dispatch, want error) {
	t.Helper()
	if err := a.Dispatch.AuthorizeDispatch(context.Background(), d); !errors.Is(err, ErrPermission) {
		t.Fatalf("不得忽略治理拒绝：%v", err)
	}
	if _, err := a.Source.LoadVersion(context.Background(), d); !errors.Is(err, want) {
		t.Fatalf("版本适配结果错误：%v，应为 %v", err, want)
	}
	if got, err := a.Source.LoadInput(context.Background(), d); err != nil ||
		string(got) != `{"n":9007199254740993}` {
		t.Fatalf("输入没有按独立绑定原样返回：%v", err)
	}
}

type testHTTPAuthority struct {
	p WorkloadPrincipal
}

func (a testHTTPAuthority) Authenticate(
	ctx context.Context, token, aud, action string,
) (WorkloadPrincipal, error) {
	if m, ok := MetadataFromContext(ctx); !ok || m.RequestID == "" || m.TraceParent == "" || aud != engineAudience {
		return WorkloadPrincipal{}, ErrAuthorityUnavailable
	}
	p := a.p
	switch token {
	case "governance":
		if action != "listWorkflowNodeCapabilities" && action != "verifyWorkflowNodeProof" {
			return p, nil
		}
	case "proof-only":
		if action == "verifyWorkflowNodeProof" {
			return p, nil
		}
	case "definition":
		if action == "listWorkflowNodeCapabilities" {
			return p, nil
		}
	case "other-reader", "redacted", "hidden", "detail-only":
		if strings.HasPrefix(action, "get") || strings.HasPrefix(action, "list") {
			p.CallerRef = token
			return p, nil
		}
	case "other-tenant":
		p.TenantID = "unrelated"
		return p, nil
	case "expired-workload":
		return WorkloadPrincipal{}, ErrAuthenticationExpired
	case "identity-down":
		return WorkloadPrincipal{}, errors.New("伪造上游敏感内部错误")
	default:
		return WorkloadPrincipal{}, ErrAuthentication
	}
	return WorkloadPrincipal{}, ErrPermission
}

func (a testHTTPAuthority) Authorize(_ context.Context, p WorkloadPrincipal, x HTTPAccess) (HTTPVisibility, error) {
	if p.CallerRef == "hidden" {
		return HTTPVisibility{}, ErrNotFound
	}
	if x.Action == "listWorkflowNodeCapabilities" {
		return HTTPVisibility{ViewRef: "registry-view",
			Capabilities: []string{"if_else", "mcp_tool", "start"}}, nil
	}
	if x.TaskID == "" || x.AttemptID == "" {
		return HTTPVisibility{}, ErrPermission
	}
	view := "current-view"
	if x.Action == "listWorkflowRunEvents" {
		if p.CallerRef == "detail-only" {
			return HTTPVisibility{}, ErrPermission
		}
		view = "current-event-view"
	}
	visible := p.CallerRef != "redacted"
	return HTTPVisibility{ViewRef: view, Result: visible, Checkpoint: visible, NodeResults: visible}, nil
}

// 用夹具模拟监听地址，只验证接线准入，不代表真实网络或生产证书验收。
type serviceListenerFixture struct {
	net.Listener
	address net.Addr
}

func (l serviceListenerFixture) Addr() net.Addr { return l.address }

func TestServiceListenerNonLoopback(t *testing.T) {
	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	defer fixture.Close()
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	base := &tls.Config{
		MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: roots, Certificates: fixture.TLS.Certificates,
	}
	external := serviceListenerFixture{address: &net.TCPAddr{IP: net.IPv4zero, Port: 8443}}
	if listener, err := serviceListener(external, nil); !errors.Is(err, ErrPermission) || listener != nil {
		t.Fatalf("非回环明文应拒绝：%v", err)
	}
	for _, tc := range []struct {
		name string
		edit func(*tls.Config)
		want error
	}{
		{"双向验证", nil, nil},
		{"默认 TLS 版本", func(c *tls.Config) { c.MinVersion = 0 }, ErrPermission},
		{"可协商 TLS 1.2", func(c *tls.Config) { c.MinVersion = tls.VersionTLS12 }, ErrPermission},
		{"不支持 TLS 1.3 的上限", func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12 }, ErrPermission},
		{"仅服务端 TLS", func(c *tls.Config) { c.ClientAuth = tls.NoClientCert }, ErrPermission},
		{"客户端证书不校验链", func(c *tls.Config) { c.ClientAuth = tls.RequireAnyClientCert }, ErrPermission},
		{"客户端证书可省略", func(c *tls.Config) { c.ClientAuth = tls.VerifyClientCertIfGiven }, ErrPermission},
		{"未指定客户端 CA", func(c *tls.Config) { c.ClientCAs = nil }, ErrPermission},
		{"空客户端 CA", func(c *tls.Config) { c.ClientCAs = x509.NewCertPool() }, ErrPermission},
		{"缺服务端证书", func(c *tls.Config) { c.Certificates = nil }, ErrInput},
		{"可替换配置的回调", func(c *tls.Config) {
			c.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, nil }
		}, ErrPermission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base.Clone()
			if tc.edit != nil {
				tc.edit(cfg)
			}
			listener, err := serviceListener(external, cfg)
			if !errors.Is(err, tc.want) || ((listener == nil) != (tc.want != nil)) || listener == external {
				t.Fatalf("非回环监听准入结果错误：%v", err)
			}
		})
	}
}

func TestServiceListenerLoopbackAndNonTCP(t *testing.T) {
	// 回环仍允许原有回调式服务端证书配置。
	localTLS := &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		return nil, nil
	}}
	for _, ip := range []string{"127.0.0.1", "::1", "::ffff:127.0.0.1"} {
		local := serviceListenerFixture{address: &net.TCPAddr{IP: net.ParseIP(ip), Port: 8443}}
		if listener, err := serviceListener(local, nil); err != nil || listener != local {
			t.Fatalf("回环明文行为改变：%v", err)
		}
		listener, err := serviceListener(local, localTLS)
		if err != nil || listener == nil || listener == local {
			t.Fatalf("回环 TLS 行为改变：%v", err)
		}
	}
	other := serviceListenerFixture{address: &net.UnixAddr{Net: "unix", Name: "测试套接字"}}
	for _, cfg := range []*tls.Config{nil, localTLS} {
		if listener, err := serviceListener(other, cfg); !errors.Is(err, ErrPermission) || listener != nil {
			t.Fatalf("非 TCP 监听应拒绝：%v", err)
		}
	}
}

func TestEngineHTTPPostgres(t *testing.T) {
	dsn := os.Getenv("DASHU_WORKFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("仅在已迁移的临时 PostgreSQL 库测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	for _, tc := range []struct {
		name string
		run  func(*testing.T, context.Context, *pgxpool.Pool)
	}{
		{"真实监听、派发、后台执行、读取和退出", testHTTPServiceLifecycle},
		{"认证、作用域、严格正文与能力页", testHTTPValidation},
		{"异步失败在运行和终态事件中同码", testHTTPRunFailure},
		{"取消和检查点恢复原回执", testHTTPRecoveryCommands},
		{"在线节点证明仅认可当前阶段和受信工作负载", testHTTPProof},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, ctx, pool) })
	}
}

func testHTTPServiceLifecycle(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	d, f := serviceDispatch(t)
	p := WorkloadPrincipal{CallerRef: "governance", TenantID: d.TenantID, EnvironmentRef: d.EnvironmentRef}
	source := testDefinitionSource(t, d, f)
	s := testHTTPService(t, pool, p, source, &memoryCheckpointObjects{}, nil)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Serve(stop, listener, nil) }()
	client := &http.Client{Timeout: 3 * time.Second}
	call := func(method, path, bearer, key string, body any) httpAnswer {
		t.Helper()
		r := newEngineHTTPRequest(t, ctx, method, "http://"+listener.Addr().String()+path, bearer, key, body)
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return readEngineHTTPAnswer(t, resp.StatusCode, resp.Header, resp.Body)
	}
	requireHTTP(t, call("GET", "/readyz", "", "", nil), 200, 0)
	accepted := call("POST", runPath, "governance", "dispatch", bodyFromDispatch(d))
	requireHTTP(t, accepted, 202, 0)
	receipt := httpData[CommandReceipt](t, accepted)
	if accepted.headers.Get("Location") != operationPath+receipt.OperationID {
		t.Fatal("没有指向原命令回执的 Location")
	}
	runPath := runPath + "/" + receipt.RunID
	view := awaitHTTPComplete(t, ctx, call, runPath)
	if view.Epoch != "1" || view.ResultRef == nil || *view.ResultRef != schedulerResultRef {
		t.Fatalf("运行详情缺失成果或纪元不符：%+v", view)
	}
	checkHTTPPages(t, call, runPath, view.Cursor)
	checkHTTPReceipts(t, call, d, receipt)
	cancel()
	if err := receiveQueueResult(t, ctx, done); err != nil {
		t.Fatalf("服务未干净退出：%v", err)
	}
}

// testDefinitionSource 用真实 TLS 传输合成投影，独立保留输入读侧，避免替换生产权威。
func testDefinitionSource(t *testing.T, d Dispatch, f fixture) Source {
	t.Helper()
	v := f.version
	wanted := "/internal/v1/workflow-definitions/" + v.WorkflowID + "/versions/" + v.VersionID
	data := map[string]any{
		"workflow_id": v.WorkflowID, "version_id": v.VersionID, "purpose": v.Purpose,
		"definition_digest": d.Binding.DefinitionDigest, "manifest_digest": d.Binding.ManifestDigest,
		"dsl": v.Definition, "dependency_manifest": v.Manifest,
		"engine_compatibility": map[string]string{"dsl_schema_version": "1.0", "engine_contract_major": "1"},
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != wanted ||
			r.Header.Get("Authorization") != "Bearer test-engine" ||
			r.Header.Get("X-Workflow-Dispatch-Grant") != "fresh-test-grant" {
			t.Error("后台快照请求未携带原派发坐标")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": data})
	}))
	t.Cleanup(server.Close)
	access := func(_ context.Context, got Dispatch) (string, string, error) {
		sameScope := got.TenantID == d.TenantID && got.EnvironmentRef == d.EnvironmentRef
		if !sameScope || got.GrantRef != "" || got.TaskID != d.TaskID ||
			got.AttemptID != d.AttemptID || got.Binding != d.Binding {
			t.Error("授权查询未绑定持久派发，或泄漏了启动授权")
			return "", "", ErrPermission
		}
		return "test-engine", "fresh-test-grant", nil
	}
	src, err := NewDefinitionSource(server.URL, server.Client().Transport, access, f.LoadInput)
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func checkHTTPReceipts(t *testing.T, call engineHTTPCall, d Dispatch, receipt CommandReceipt) {
	t.Helper()
	path := operationPath + receipt.OperationID
	got := call("GET", path, "governance", "", nil)
	requireHTTP(t, got, 200, 0)
	requireHTTP(t, call("GET", path, "hidden", "", nil), 404, 404001)
	requireHTTP(t, call("GET", path, "other-tenant", "", nil), 404, 404001)
	if v := httpData[CommandReceipt](t, got); v != receipt {
		t.Fatalf("查询并未读到原命令：%+v", v)
	}
	replay := call("POST", runPath, "governance", "dispatch", bodyFromDispatch(d))
	if v := httpData[CommandReceipt](t, replay); replay.status != 202 || v != receipt {
		t.Fatalf("完成后未重放原受理：%+v", replay)
	}
	d.TaskID += "-other"
	requireHTTP(t, call("POST", runPath, "governance", "dispatch", bodyFromDispatch(d)), 409, 409002)
}

func checkHTTPPages(t *testing.T, call engineHTTPCall, path, finalCursor string) {
	t.Helper()
	nodes := call("GET", path+"/node-executions?limit=2", "governance", "", nil)
	requireHTTP(t, nodes, 200, 0)
	n := httpData[nodePage](t, nodes)
	if len(n.Items) != 2 || n.Next == nil || n.Items[0].IterationPath == nil {
		t.Fatalf("首节点页不符：%+v", n)
	}
	second := path + "/node-executions?cursor=" + url.QueryEscape(*n.Next)
	requireHTTP(t, call("GET", second+"&node_id=end", "governance", "", nil), 409, 409001)
	next := httpData[nodePage](t, call("GET", second, "governance", "", nil))
	if len(next.Items) != 3 || next.Next != nil || next.Items[0].ID == n.Items[1].ID {
		t.Fatalf("节点分页重复或漏读：%+v", next)
	}
	first := httpData[eventPage](t, call("GET", path+"/events?limit=1", "governance", "", nil))
	if len(first.Items) != 1 || first.Items[0].Seq != "1" || first.Next == nil || *first.Next != first.Resume {
		t.Fatalf("事件页或水位不符：%+v", first)
	}
	events := path + "/events?cursor="
	requireHTTP(t, call("GET", events+url.QueryEscape(first.Resume), "other-reader", "", nil), 409, 409001)
	requireHTTP(t, call("GET", events+url.QueryEscape(first.Resume)+"A", "governance", "", nil), 409, 409001)
	tail := httpData[eventPage](t, call("GET", events+url.QueryEscape(finalCursor), "governance", "", nil))
	if tail.Items == nil || len(tail.Items) != 0 || tail.Resume != finalCursor || tail.Next != nil {
		t.Fatalf("从运行尾游标读取异常：%+v", tail)
	}
	requireHTTP(t, call("GET", path, "other-tenant", "", nil), 404, 404001)
	requireHTTP(t, call("GET", path, "hidden", "", nil), 404, 404001)
	if v := httpData[runView](t, call("GET", path, "redacted", "", nil)); v.ResultRef != nil {
		t.Fatal("状态读取权限不能暴露成果引用")
	}
	detail := call("GET", path, "detail-only", "", nil)
	requireHTTP(t, detail, 200, 0)
	deniedCursor := httpData[runView](t, detail).Cursor
	if deniedCursor == "" || strings.HasPrefix(deniedCursor, strings.Split(finalCursor, ".")[0]+".") {
		t.Fatal("无事件权限的游标不应携带原事件位置")
	}
	requireHTTP(t, call("GET", events+url.QueryEscape(deniedCursor), "detail-only", "", nil), 403, 403001)
	t.Run("隐藏成果仍推进水位", func(t *testing.T) { checkHiddenEventWindow(t, call, path) })
}

func checkHiddenEventWindow(t *testing.T, call engineHTTPCall, path string) {
	t.Helper()
	events := path + "/events?limit=1"
	cursor := ""
	for i := 0; i < 100; i++ {
		requestPath := events
		if cursor != "" {
			requestPath += "&cursor=" + url.QueryEscape(cursor)
		}
		got := call("GET", requestPath, "redacted", "", nil)
		requireHTTP(t, got, 200, 0)
		page := httpData[eventPage](t, got)
		if page.Items == nil || page.Resume == cursor {
			t.Fatalf("事件页未推进或未返回数组：%+v", page)
		}
		if len(page.Items) == 0 {
			follow := path + "/events?cursor=" + url.QueryEscape(page.Resume)
			resumed := call("GET", follow, "redacted", "", nil)
			requireHTTP(t, resumed, 200, 0)
			for _, event := range httpData[eventPage](t, resumed).Items {
				if event.Kind == "RESULT_AVAILABLE" {
					t.Fatal("从隐藏事件页续读时暴露了成果")
				}
			}
			return
		}
		if page.Items[0].Kind == "RESULT_AVAILABLE" || page.Next == nil {
			t.Fatalf("成果事件未隐藏或事件流提前结束：%+v", page)
		}
		cursor = *page.Next
	}
	t.Fatal("未读到被隐藏的成果事件窗口")
}

func testHTTPValidation(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	d, f := serviceDispatch(t)
	p := WorkloadPrincipal{CallerRef: "governance", TenantID: d.TenantID, EnvironmentRef: d.EnvironmentRef}
	s := testHTTPService(t, pool, p, f, &memoryCheckpointObjects{}, nil)
	call := handlerCaller(t, ctx, s)
	for _, tc := range []struct {
		name, token, key, body string
		status, code           int
	}{
		{"无令牌", "", "", `{}`, 401, 401001},
		{"定义身份不能派发", "definition", "good", `{}`, 403, 403001},
		{"身份依赖错误", "identity-down", "good", `{}`, 503, 503002},
		{"未知字段不允许", "governance", "good", `{"tenant_id":"arbitrary"}`, 400, 400001},
		{"拒绝重复和大小写折叠", "governance", "good", `{"task_id":"a","TASK_ID":"b"}`, 400, 400001},
		{"拒绝单个非契约大小写", "governance", "good", `{"TASK_ID":"b"}`, 400, 400001},
		{"拒绝显式空值", "governance", "good", `{"budget_ref":null}`, 400, 400001},
		{"缺原请求键", "governance", "", `{}`, 400, 400002},
		{"缺必填字段", "governance", "good", `{}`, 400, 400002},
		{"凭据确认过期", "expired-workload", "good", `{}`, 401, 401002},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := call("POST", runPath, tc.token, tc.key, json.RawMessage(tc.body))
			requireHTTP(t, got, tc.status, tc.code)
			if bytes.Contains(got.body, []byte("敏感内部")) {
				t.Fatal("不应透出身份权威响应原文")
			}
		})
	}
	caps := "/internal/v1/workflow-node-capabilities"
	got := call("GET", caps+"?type=mcp_tool", "definition", "", nil)
	requireHTTP(t, got, 200, 0)
	v := httpData[struct{ Items []nodeCapability }](t, got)
	if len(v.Items) != 1 || v.Items[0].Availability != "DISABLED" || !json.Valid(v.Items[0].Config) {
		t.Fatalf("未接入真实资源时不能报可用：%+v", v.Items)
	}
	requireHTTP(t, call("GET", caps+"?limit=101", "definition", "", nil), 400, 400002)
	requireHTTP(t, call("GET", caps+"?type=start&type=end", "definition", "", nil), 400, 400002)
}

type rejectedInputSource struct{ fixture }

func (rejectedInputSource) LoadInput(context.Context, Dispatch) (json.RawMessage, error) {
	return nil, ErrPermission
}

func testHTTPRunFailure(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	d, f := serviceDispatch(t)
	p := WorkloadPrincipal{CallerRef: "governance", TenantID: d.TenantID, EnvironmentRef: d.EnvironmentRef}
	s := testHTTPService(t, pool, p, rejectedInputSource{f}, &memoryCheckpointObjects{}, nil)
	call := handlerCaller(t, ctx, s)
	accepted := call("POST", runPath, "governance", "failure", bodyFromDispatch(d))
	requireHTTP(t, accepted, 202, 0)
	receipt := httpData[CommandReceipt](t, accepted)
	coordinate := RunCoordinate{
		TenantID: d.TenantID, EnvironmentRef: d.EnvironmentRef, RunID: receipt.RunID, Epoch: 1,
	}
	if _, err := s.queue.scheduler.Execute(ctx, coordinate, "failure-worker"); !errors.Is(err, ErrPermission) {
		t.Fatalf("执行结果 = %v，期望权限拒绝", err)
	}
	path := runPath + "/" + receipt.RunID
	view := call("GET", path, "governance", "", nil)
	requireHTTP(t, view, 200, 0)
	state := httpData[struct {
		State       State `json:"state"`
		FailureCode int   `json:"failure_code"`
	}](t, view)
	events := call("GET", path+"/events", "governance", "", nil)
	requireHTTP(t, events, 200, 0)
	page := httpData[struct {
		Items []struct {
			Kind        string `json:"kind"`
			State       State  `json:"state"`
			FailureCode int    `json:"failure_code"`
		} `json:"items"`
	}](t, events)
	if state.State != Failed || state.FailureCode != 403001 || len(page.Items) != 3 {
		t.Fatalf("异步运行失败事实不完整：%+v，%+v", state, page.Items)
	}
	terminal := page.Items[len(page.Items)-1]
	if terminal.Kind != "RUN_STATE" || terminal.State != state.State || terminal.FailureCode != state.FailureCode {
		t.Fatalf("终态事件和运行快照不一致：%+v，%+v", terminal, state)
	}
}

// 使用完整派发正文区分省略可选字段和显式空值，避免因必填字段缺失而误判测试通过。
func TestHTTPOptionalReferences(t *testing.T) {
	d, _ := serviceDispatch(t)
	b := bodyFromDispatch(d)
	b.BudgetRef = ""
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, field string
		valid       bool
	}{
		{"省略预算引用", "", true},
		{"有效预算引用", `,"budget_ref":"budget-v1"`, true},
		{"空预算引用", `,"budget_ref":""`, false},
		{"null 预算引用", `,"budget_ref":null`, false},
		{"数字预算引用", `,"budget_ref":123`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := string(raw[:len(raw)-1]) + tc.field + "}"
			r := httptest.NewRequest("POST", runPath, strings.NewReader(payload))
			r.Header.Set("Content-Type", "application/json")
			var decoded startBody
			err := httpwire.BodyJSON(httptest.NewRecorder(), r, &decoded)
			if (err == nil) != tc.valid {
				t.Fatalf("正文校验结果不符：%v", err)
			}
		})
	}
}

func testHTTPRecoveryCommands(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	run, f, objects, req := seedWaitingCheckpoint(t, ctx, pool)
	p := WorkloadPrincipal{CallerRef: "governance", TenantID: run.TenantID, EnvironmentRef: run.EnvironmentRef}
	s := testHTTPService(t, pool, p, f, objects, nil)
	call := handlerCaller(t, ctx, s)
	path := runPath + "/" + run.RunID
	requireHTTP(t, call("GET", path, "redacted", "", nil), 200, 0)
	if view := httpData[runView](t, call("GET", path, "redacted", "", nil)); view.CheckpointID != nil {
		t.Fatal("不应泄露检查点引用")
	}
	body := resumeBody{CheckpointID: req.CheckpointID, DecisionRef: req.DecisionRef, Epoch: "1"}
	r := call("POST", path+"/resumptions", "governance", "resume", body)
	requireHTTP(t, r, 202, 0)
	v := httpData[CommandReceipt](t, r)
	retry := call("POST", path+"/resumptions", "governance", "resume", body)
	if got := httpData[CommandReceipt](t, retry); retry.status != 202 || got != v {
		t.Fatal("恢复重放改变了回执")
	}
	requireHTTP(t, call("POST", path+"/cancellations", "governance", "cancel-old",
		cancelBody{DecisionRef: "cancel", Epoch: "1"}), 409, 409001)
	b := cancelBody{DecisionRef: "cancel", Epoch: "2"}
	requireHTTP(t, call("POST", path+"/cancellations", "governance", "cancel", b), 202, 0)
	noop := call("POST", path+"/cancellations", "governance", "cancel-again", b)
	requireHTTP(t, noop, 200, 0)
	if x := httpData[CommandReceipt](t, noop); x.Kind != "CANCEL" || x.Status != "NOOP" {
		t.Fatalf("取消无操作回执不符：%+v", x)
	}
}

func testHTTPProof(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	store, owner, node := seedExecution(t, ctx, pool)
	inv := raceIntents(t, ctx, store, owner, node)
	_, f := serviceDispatch(t)
	p := WorkloadPrincipal{CallerRef: "governance", TenantID: owner.TenantID, EnvironmentRef: owner.EnvironmentRef}
	call := handlerCaller(t, ctx, testHTTPService(t, pool, p, f, &memoryCheckpointObjects{}, nil))
	path := "/internal/v1/workflow-node-proof-verifications"
	b := proofBody{Phase: "ISSUE", AuthorizationRef: "proof-" + inv,
		TaskID: "task", AttemptID: "try", RunID: owner.RunID,
		NodeExecutionID: node, Epoch: "1",
		VersionID: "00000000-0000-4000-8000-000000000003", InvocationID: inv,
		ResourceVersionRef: "orders-v1", Action: "lookup", ToolRef: "get_order"}
	requireHTTP(t, call("POST", path, "governance", "", b), 403, 403001)
	issue := call("POST", path, "proof-only", "", b)
	requireHTTP(t, issue, 200, 0)
	v := httpData[map[string]any](t, issue)
	if v["execution_subject_ref"] != "scheduler" || v["phase"] != "ISSUE" ||
		v["authorization_ref"] != b.AuthorizationRef {
		t.Fatalf("当前证明回显不符：%+v", v)
	}
	if err := store.MarkDispatched(ctx, owner, node, inv); err != nil {
		t.Fatal(err)
	}
	requireHTTP(t, call("POST", path, "proof-only", "", b), 403, 403001)
	b.Phase = "VERIFY"
	requireHTTP(t, call("POST", path, "proof-only", "", b), 200, 0)
	b.TaskID = "different-task"
	requireHTTP(t, call("POST", path, "proof-only", "", b), 403, 403001)
}

type engineHTTPCall func(method, path, bearer, key string, body any) httpAnswer

type httpAnswer struct {
	status  int
	headers http.Header
	body    []byte
}

func handlerCaller(t *testing.T, ctx context.Context, s *Service) engineHTTPCall {
	t.Helper()
	handler := s.Handler()
	return func(method, path, token, key string, body any) httpAnswer {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, newEngineHTTPRequest(t, ctx, method, path, token, key, body))
		return httpAnswer{status: w.Code, headers: w.Header(), body: w.Body.Bytes()}
	}
}

func newEngineHTTPRequest(
	t *testing.T, ctx context.Context, method, path, token, key string, body any,
) *http.Request {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	r, err := http.NewRequestWithContext(ctx, method, path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	return r
}

func readEngineHTTPAnswer(t *testing.T, status int, headers http.Header, body io.Reader) httpAnswer {
	t.Helper()
	raw, err := io.ReadAll(io.LimitReader(body, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	return httpAnswer{status: status, headers: headers, body: raw}
}

func requireHTTP(t *testing.T, answer httpAnswer, status, code int) {
	t.Helper()
	var envelope struct {
		Code int `json:"code"`
	}
	if err := json.Unmarshal(answer.body, &envelope); err != nil ||
		answer.status != status || envelope.Code != code {
		t.Fatalf("HTTP %d/业务码 %d，预期 %d/%d；%s；%v",
			answer.status, envelope.Code, status, code, answer.body, err)
	}
	if answer.headers.Get("Cache-Control") != "no-store" || answer.headers.Get("X-Request-ID") == "" ||
		answer.headers.Get("traceparent") == "" {
		t.Fatalf("缺失通用响应头：%v", answer.headers)
	}
}

func httpData[T any](t *testing.T, answer httpAnswer) T {
	t.Helper()
	var envelope struct {
		Data T `json:"data"`
	}
	if err := json.Unmarshal(answer.body, &envelope); err != nil || answer.status >= 400 {
		t.Fatalf("无法读回 HTTP data：%d %s %v", answer.status, answer.body, err)
	}
	return envelope.Data
}

func awaitHTTPComplete(t *testing.T, ctx context.Context, call engineHTTPCall, path string) runView {
	t.Helper()
	limit, stop := context.WithTimeout(ctx, 4*time.Second)
	defer stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		view := httpData[runView](t, call("GET", path, "governance", "", nil))
		if view.State == Succeeded {
			return view
		}
		if view.State != Queued && view.State != Running {
			t.Fatalf("运行未按预期推进：%+v", view)
		}
		select {
		case <-limit.Done():
			t.Fatal("没有观察到后台队列推进")
		case <-tick.C:
		}
	}
}

func serviceDispatch(t *testing.T) (Dispatch, fixture) {
	t.Helper()
	d := makePersistentRequest(t)
	graph := strings.Replace(branchGraph, `"workflow_id":"orders"`, `"workflow_id":"`+d.Binding.WorkflowID+`"`, 1)
	f, req := newFixture(t, graph, `[]`, `{"use_left":true}`)
	d.Binding.DefinitionDigest, d.Binding.ManifestDigest = req.Binding.DefinitionDigest, req.Binding.ManifestDigest
	f.version.WorkflowID, f.version.VersionID = d.Binding.WorkflowID, d.Binding.VersionID
	return d, f
}

func bodyFromDispatch(d Dispatch) startBody {
	return startBody{TaskID: d.TaskID, AttemptID: d.AttemptID, WorkflowID: d.Binding.WorkflowID,
		VersionID: d.Binding.VersionID, DefinitionDigest: d.Binding.DefinitionDigest,
		ManifestDigest: d.Binding.ManifestDigest, InputRef: d.InputRef, Deadline: d.Deadline,
		Purpose: d.Purpose, GrantRef: d.GrantRef, BudgetRef: d.BudgetRef, ReleaseRef: d.ReleaseRef}
}

func testHTTPService(
	t *testing.T, pool *pgxpool.Pool, p WorkloadPrincipal, src Source, cp CheckpointObjects,
	policy LocalPausePolicy,
) *Service {
	t.Helper()
	d := ServiceDependencies{DB: pool, HTTPAuth: testHTTPAuthority{p}, Dispatch: guard{}, Source: src,
		Results: resultWriterFunc(storeTestQueueResult), Checkpoints: cp, Pause: policy,
		QueueError: func(error) {},
		Cancel:     cancelGuardFunc(func(context.Context, string, CancelRequest) error { return nil }),
		Resume:     resumeGuardFunc(func(context.Context, string, ResumeRequest) error { return nil })}
	opt := ServiceOptions{QueueScope: QueueScope{TenantID: p.TenantID, EnvironmentRef: p.EnvironmentRef},
		WorkerRef: "local-engine", LeaseTTL: 2 * time.Second, QueuePoll: 10 * time.Millisecond,
		CursorKey: bytes.Repeat([]byte{1}, 32)}
	s, err := NewService(opt, d)
	if err != nil || s == nil {
		t.Fatalf("组装服务：%v", err)
	}
	return s
}
