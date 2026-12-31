package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	engine "dashu-ai/workflow-engine"
)

func configEnv() map[string]string {
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	return map[string]string{
		"LISTEN": "127.0.0.1:18443", "TENANT_ID": "tenant-isolated",
		"ENVIRONMENT_REF": "test", "WORKER_REF": "worker",
		"RUNTIME_DSN":    "postgres://runtime:runtime-secret@primary.invalid/workflow?sslmode=verify-full",
		"CHECKPOINT_DSN": "postgres://object:object-secret@primary.invalid/workflow?sslmode=verify-full",
		"CURSOR_KEY":     key, "CHECKPOINT_ACTIVE_KEY": "v2", "CHECKPOINT_KEYS": "v1=" + key + ",v2=" + key,
	}
}

func getter(values map[string]string) func(string) string {
	return func(k string) string { return values[strings.TrimPrefix(k, envPrefix)] }
}

// 无法解析的数据库主机仍可通过静态检查，证明检查没有 DNS、连接或权威依赖。
func TestEntryFailsClosed(t *testing.T) {
	var out, stderr bytes.Buffer
	factory := func(context.Context, engine.QueueScope) (engine.ServiceDependencies, error) {
		t.Fatal("静态检查不能调用权威装配")
		return engine.ServiceDependencies{}, nil
	}
	if code := entry([]string{"--check-config"}, getter(configEnv()), &out, &stderr, factory); code != 0 ||
		!strings.Contains(out.String(), "未联网") || stderr.Len() != 0 {
		t.Fatalf("静态校验失败：%d，%s %s", code, out.String(), stderr.String())
	}
	badEnv := func(string) string { t.Fatal("缺权威时不得读取运行配置"); return "" }
	if code := entry(nil, badEnv, io.Discard, &stderr, nil); code != 1 ||
		!strings.Contains(stderr.String(), "拒绝启动") {
		t.Fatalf("未接线进程未拒绝：%d，%s", code, stderr.String())
	}
	badFactory := func(context.Context, engine.QueueScope) (engine.ServiceDependencies, error) {
		return engine.ServiceDependencies{}, errors.New("opaque-upstream-secret")
	}
	stderr.Reset()
	if code := entry(nil, getter(configEnv()), io.Discard, &stderr, badFactory); code != 1 ||
		strings.Contains(stderr.String(), "opaque-upstream-secret") {
		t.Fatalf("适配器错误未正确收口：%d，%s", code, stderr.String())
	}
}

func TestAssemblyRejectsIncompleteDependencies(t *testing.T) {
	for _, tc := range []struct {
		name    string
		factory authorityFactory
	}{
		{"缺少工厂", nil},
		{"缺少必需端口", func(context.Context, engine.QueueScope) (engine.ServiceDependencies, error) {
			return engine.ServiceDependencies{}, nil
		}},
		{"权威装配错误", func(context.Context, engine.QueueScope) (engine.ServiceDependencies, error) {
			return engine.ServiceDependencies{}, errors.New("upstream-sensitive")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, stderr bytes.Buffer
			code := entry([]string{"--check-assembly"}, getter(configEnv()), &out, &stderr, tc.factory)
			if code != 1 || out.Len() != 0 || stderr.String() != errMissingAuthorities.Error()+"\n" {
				t.Fatalf("失败预检不应返回就绪标记或上游原始错误：退出码 %d", code)
			}
		})
	}
}

func TestConfigRejectsUnsafeValues(t *testing.T) {
	for _, tc := range []struct{ name, field, value, want string }{
		{"非回环明文", "LISTEN", "0.0.0.0:18443", "TLS_CERT"},
		{"禁止监听名称解析", "LISTEN", "remote.invalid:18443", "LISTEN"},
		{"半套证书", "TLS_KEY", "opaque-secret", "TLS_CERT"},
		{"不认证主机", "RUNTIME_DSN", "postgres://runtime:secret@db.invalid/w?sslmode=require", "RUNTIME_DSN"},
		{"多主机回退", "RUNTIME_DSN", "postgres://runtime:secret@a,b/w?sslmode=verify-full", "RUNTIME_DSN"},
		{"角色覆盖", "RUNTIME_DSN", "postgres://runtime@db/w?sslmode=verify-full&user=x", "RUNTIME_DSN"},
		{"同角色", "CHECKPOINT_DSN", "postgres://runtime:secret@db.invalid/w?sslmode=verify-full",
			"CHECKPOINT_DSN"},
		{"缺少受管作用域", "TENANT_ID", "", "TENANT_ID"},
		{"租约过短", "LEASE_TTL", "5ms", "LEASE_TTL"},
		{"轮询过长", "QUEUE_POLL", "3m", "QUEUE_POLL"},
		{"游标密钥损坏", "CURSOR_KEY", "opaque-secret", "CURSOR_KEY"},
		{"不存在的活动版本", "CHECKPOINT_ACTIVE_KEY", "v3", "CHECKPOINT_ACTIVE_KEY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := configEnv()
			v[tc.field] = tc.value
			_, err := readConfig(getter(v))
			if err == nil || !strings.Contains(err.Error(), tc.want) ||
				strings.Contains(err.Error(), "secret") {
				t.Fatalf("配置未安全拒绝：%v", err)
			}
		})
	}
	c, err := readConfig(getter(configEnv()))
	if err != nil {
		t.Fatal(err)
	}
	if c.runtime.ConnConfig.TLSConfig.MinVersion != tls.VersionTLS12 || len(c.checkpointKeys) != 2 ||
		c.options.LeaseTTL != 15*time.Second {
		t.Fatal("未保留默认边界或历史检查点读密钥")
	}
}

func TestListenTLSConfig(t *testing.T) {
	root := makeListenCert(t, "测试客户端 CA", 1, tls.Certificate{}, 0)
	server := makeListenCert(t, "测试服务端", 2, root, x509.ExtKeyUsageServerAuth)
	cert, key := writeListenPair(t, server)
	ca := writeListenFile(t, "CERTIFICATE", root.Certificate[0])
	leaf := writeListenFile(t, "CERTIFICATE", server.Certificate[0])
	malformed := writeListenFile(t, "CERTIFICATE", []byte("无效证书"))
	const external, local = "0.0.0.0:18443", "127.0.0.1:18443"
	for _, tc := range []struct{ name, addr, cert, key, ca, field string }{
		{"客户端 CA 文件不存在", external, cert, key, filepath.Join(ca, "secret"), "TLS_CLIENT_CA"},
		{"客户端 CA 格式不合法", external, cert, key, malformed, "TLS_CLIENT_CA"},
		{"回环 CA 格式不合法也不能降级", local, cert, key, malformed, "TLS_CLIENT_CA"},
		{"叶证书不能作为 CA", external, cert, key, leaf, "TLS_CLIENT_CA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := configEnv()
			v["LISTEN"], v["TLS_CERT"], v["TLS_KEY"], v["TLS_CLIENT_CA"] = tc.addr, tc.cert, tc.key, tc.ca
			if _, err := readConfig(getter(v)); err == nil || err.Error() != invalid(tc.field).Error() {
				t.Fatalf("应只报告配置字段 %s：%v", tc.field, err)
			}
		})
	}
	for _, addr := range []string{external, local} {
		cfg, err := listenSecurity(addr, cert, key, ca)
		if err != nil || cfg == nil || cfg.MinVersion != tls.VersionTLS13 ||
			cfg.ClientAuth != tls.RequireAndVerifyClientCert {
			t.Fatalf("显式 CA 应启用双向 TLS：%s，%v", addr, err)
		}
	}
	cfg, err := listenSecurity(local, cert, key, "")
	if err != nil || cfg == nil || cfg.MinVersion != tls.VersionTLS12 || cfg.ClientAuth != tls.NoClientCert {
		t.Fatalf("应保留回环单向 TLS：%v", err)
	}
}

func TestListenSecurityWithoutFiles(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:18443", "[::1]:18443", "[::ffff:127.0.0.1]:18443"} {
		if cfg, err := listenSecurity(addr, "", "", ""); cfg != nil || err != nil {
			t.Fatalf("应保留回环明文：%s，%v", addr, err)
		}
	}
	for _, addr := range []string{"0.0.0.0:18443", "[::]:18443"} {
		_, err := listenSecurity(addr, "不得读取", "不得读取", "")
		if err == nil || err.Error() != invalid("TLS_CLIENT_CA").Error() {
			t.Fatalf("非回环缺 CA 应在读取证书前拒绝：%s，%v", addr, err)
		}
	}
	_, err := listenSecurity("127.0.0.1:18443", "", "", "不得读取")
	if err == nil || err.Error() != invalid("TLS_CERT / TLS_KEY").Error() {
		t.Fatalf("仅配置 CA 时回环不得降级为明文：%v", err)
	}
}

func TestParseClientCARejectsInvalid(t *testing.T) {
	root := makeListenCert(t, "测试 CA", 1, tls.Certificate{}, 0)
	leaf := makeListenCert(t, "测试客户端", 2, root, x509.ExtKeyUsageClientAuth)
	malformed := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("无效证书")})
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Certificate[0]})
	for _, data := range [][]byte{nil, malformed, leafPEM} {
		if pool, err := parseClientCAs(data); pool != nil || err == nil {
			t.Fatal("空文件、无效证书或叶证书不能配置为客户端 CA")
		}
	}
}

// 使用临时测试证书验证实际握手，而不是仅核对配置字段。
func TestListenMutualTLS(t *testing.T) {
	serverCA := makeListenCert(t, "测试服务端 CA", 1, tls.Certificate{}, 0)
	clientCA := makeListenCert(t, "测试客户端 CA", 2, tls.Certificate{}, 0)
	server := makeListenCert(t, "测试服务端", 3, serverCA, x509.ExtKeyUsageServerAuth)
	trusted := makeListenCert(t, "受信客户端", 4, clientCA, x509.ExtKeyUsageClientAuth)
	foreign := makeListenCert(t, "不受信客户端", 5, serverCA, x509.ExtKeyUsageClientAuth)
	wrongUse := makeListenCert(t, "客户端 CA 签发的服务端证书", 6, clientCA, x509.ExtKeyUsageServerAuth)
	clientRoots, err := parseClientCAs(pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: clientCA.Certificate[0],
	}))
	if err != nil {
		t.Fatal(err)
	}
	security := listenTLS(server, clientRoots)
	serverRoots := x509.NewCertPool()
	serverRoots.AddCert(serverCA.Leaf)
	for _, tc := range []struct {
		name    string
		peer    tls.Certificate
		version uint16
		ok      bool
	}{
		{"合法客户端", trusted, tls.VersionTLS13, true},
		{"缺少客户端证书", tls.Certificate{}, tls.VersionTLS13, false},
		{"不受信客户端", foreign, tls.VersionTLS13, false},
		{"证书用途错误", wrongUse, tls.VersionTLS13, false},
		{"旧 TLS 不能降级", trusted, tls.VersionTLS12, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := &tls.Config{
				ServerName: "localhost", RootCAs: serverRoots, MaxVersion: tc.version,
				// 让服务端根据证书颁发者和用途决定是否拒绝，而不是由客户端过滤候选证书。
				GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
					return &tc.peer, nil
				},
			}
			verifyListenHandshake(t, security, peer, tc.ok)
		})
	}
}

func verifyListenHandshake(t *testing.T, security, peer *tls.Config, ok bool) {
	t.Helper()
	listener, err := tls.Listen("tcp4", "127.0.0.1:0", security)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	peerConn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer peerConn.Close()
	serverConn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer serverConn.Close()
	server := serverConn.(*tls.Conn)
	client := tls.Client(peerConn, peer)
	done := make(chan error, 1)
	go func() { done <- server.HandshakeContext(ctx) }()
	clientErr := client.HandshakeContext(ctx)
	serverErr := <-done
	if ctx.Err() != nil || (serverErr == nil) != ok || (ok && clientErr != nil) {
		t.Fatalf("握手结果不符：服务端 %v，客户端 %v，上下文 %v", serverErr, clientErr, ctx.Err())
	}
	if ok && len(server.ConnectionState().VerifiedChains) == 0 {
		t.Fatal("握手未验证客户端证书链")
	}
}

// 测试材料只在内存生成；静态配置从专用临时目录装入。
func makeListenCert(t *testing.T, name string, serial int64, issuer tls.Certificate,
	usage x509.ExtKeyUsage,
) tls.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: issuer.Leaf == nil, KeyUsage: x509.KeyUsageDigitalSignature,
	}
	if leaf.IsCA {
		leaf.KeyUsage |= x509.KeyUsageCertSign
		issuer = tls.Certificate{PrivateKey: key, Leaf: leaf}
	} else {
		leaf.ExtKeyUsage = []x509.ExtKeyUsage{usage}
		leaf.DNSNames = []string{"localhost"}
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, issuer.Leaf, pub, issuer.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: parsed}
}

func writeListenPair(t *testing.T, pair tls.Certificate) (string, string) {
	t.Helper()
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	return writeListenFile(t, "CERTIFICATE", pair.Certificate[0]), writeListenFile(t, "PRIVATE KEY", key)
}

func writeListenFile(t *testing.T, kind string, der []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

// 集成测试使用唯一隔离库和分别授权的角色；拒绝式替身不会创建运行或访问任何真实资源。
func TestProcessPostgres(t *testing.T) {
	runtimeDSN := os.Getenv("DASHU_WORKFLOW_PROCESS_RUNTIME_DSN")
	objectDSN := os.Getenv("DASHU_WORKFLOW_PROCESS_CHECKPOINT_DSN")
	if runtimeDSN == "" || objectDSN == "" {
		t.Skip("仅在隔离实库用专用账号验证进程")
	}
	v := configEnv()
	v["RUNTIME_DSN"], v["CHECKPOINT_DSN"] = runtimeDSN, objectDSN
	reservation, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	v["LISTEN"] = reservation.Addr().String()
	_ = reservation.Close()
	c, err := readConfig(getter(v))
	if err != nil {
		t.Fatal(err)
	}
	var unavailable atomic.Bool
	factory := probeFactory(&unavailable)
	unavailable.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := runProcess(ctx, c, factory, io.Discard); !errors.Is(err, engine.ErrAuthorityUnavailable) {
		t.Fatalf("真实存储正常但权威不可用应拒绝启动：%v", err)
	}
	unavailable.Store(false)
	done := make(chan error, 1)
	go func() { done <- runProcess(ctx, c, factory, io.Discard) }()
	probeReady(t, ctx, c.addr, http.StatusOK)
	unavailable.Store(true)
	probeReady(t, ctx, c.addr, http.StatusServiceUnavailable)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("取消宿主上下文后退出失败：%v", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("进程未在退出窗口内停止")
	}
}

// 使用占用的监听端口证明装配预检只检查真实存储和注入的权威，不对外监听。
func TestAssemblyPostgres(t *testing.T) {
	runtimeDSN := os.Getenv("DASHU_WORKFLOW_PROCESS_RUNTIME_DSN")
	objectDSN := os.Getenv("DASHU_WORKFLOW_PROCESS_CHECKPOINT_DSN")
	if runtimeDSN == "" || objectDSN == "" {
		t.Skip("仅在隔离实库用专用账号验证装配")
	}
	occupied, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	for _, tc := range []struct {
		name        string
		unavailable bool
		want        int
	}{
		{"已占用端口不影响预检", false, 0},
		{"权威不可用不报告就绪", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := configEnv()
			values["RUNTIME_DSN"], values["CHECKPOINT_DSN"] = runtimeDSN, objectDSN
			values["LISTEN"] = occupied.Addr().String()
			var denied atomic.Bool
			denied.Store(tc.unavailable)
			var out, stderr bytes.Buffer
			factory := probeFactory(&denied)
			code := entry([]string{"--check-assembly"}, getter(values), &out, &stderr, factory)
			marked := strings.HasPrefix(out.String(), "WORKFLOW_ENGINE_ASSEMBLY_READY=1 | ")
			leaked := strings.Contains(stderr.String(), "upstream-sensitive")
			if code != tc.want || marked != (tc.want == 0) || leaked {
				t.Fatalf("装配预检结果不符：退出码 %d", code)
			}
		})
	}
}

func probeReady(t *testing.T, ctx context.Context, addr string, want int) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		r, err := client.Get("http://" + addr + "/readyz")
		if err == nil {
			body, _ := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if r.StatusCode == want && !bytes.Contains(body, []byte("upstream-sensitive")) {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("就绪探针未返回 %d：%v", want, err)
		case <-tick.C:
		}
	}
}

func probeFactory(unavailable *atomic.Bool) authorityFactory {
	return func(context.Context, engine.QueueScope) (engine.ServiceDependencies, error) {
		deny := denyAuthorities{}
		return engine.ServiceDependencies{
			HTTPAuth: deny, Dispatch: deny, Cancel: deny, Resume: deny, Source: deny, Results: deny,
			Ready: func(context.Context) error {
				if unavailable.Load() {
					return errors.New("upstream-sensitive")
				}
				return nil
			},
		}, nil
	}
}

// 所有业务方法默认拒绝；这只用于验证进程装配、分权连接及探针生命周期。
type denyAuthorities struct{}

func (denyAuthorities) Authenticate(context.Context, string, string, string) (engine.WorkloadPrincipal, error) {
	return engine.WorkloadPrincipal{}, engine.ErrPermission
}
func (denyAuthorities) Authorize(
	context.Context, engine.WorkloadPrincipal, engine.HTTPAccess,
) (engine.HTTPVisibility, error) {
	return engine.HTTPVisibility{}, engine.ErrPermission
}
func (denyAuthorities) AuthorizeDispatch(context.Context, engine.Dispatch) error {
	return engine.ErrPermission
}
func (denyAuthorities) AuthorizeCall(context.Context, engine.Call) error { return engine.ErrPermission }
func (denyAuthorities) AuthorizeCancel(context.Context, string, engine.CancelRequest) error {
	return engine.ErrPermission
}
func (denyAuthorities) AuthorizeResume(context.Context, string, engine.ResumeRequest) error {
	return engine.ErrPermission
}
func (denyAuthorities) LoadVersion(context.Context, engine.Dispatch) (engine.Version, error) {
	return engine.Version{}, engine.ErrPermission
}
func (denyAuthorities) LoadInput(context.Context, engine.Dispatch) (json.RawMessage, error) {
	return nil, engine.ErrPermission
}
func (denyAuthorities) StoreResult(context.Context, engine.RunCoordinate, json.RawMessage) (string, error) {
	return "", engine.ErrPermission
}
