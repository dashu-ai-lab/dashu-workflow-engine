package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	engine "kaiwu-ai/workflow-engine"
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

// 集成测试使用唯一隔离库和分别授权的角色；拒绝式替身不会创建运行或访问任何真实资源。
func TestProcessPostgres(t *testing.T) {
	runtimeDSN := os.Getenv("KAIWU_WORKFLOW_PROCESS_RUNTIME_DSN")
	objectDSN := os.Getenv("KAIWU_WORKFLOW_PROCESS_CHECKPOINT_DSN")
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
	runtimeDSN := os.Getenv("KAIWU_WORKFLOW_PROCESS_RUNTIME_DSN")
	objectDSN := os.Getenv("KAIWU_WORKFLOW_PROCESS_CHECKPOINT_DSN")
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
