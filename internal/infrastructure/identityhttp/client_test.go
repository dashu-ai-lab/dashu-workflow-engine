package identityhttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	issueKey      = "issue_original_key_17"
	exchangeKey   = "exchange_original_key_19"
	issueToken    = IssueBearer("example-issue-stage")
	exchangeToken = ExchangeBearer("example-exchange-stage")
	gatewayToken  = "example-ephemeral-gateway-secret"
)

func sampleIntent() Intent {
	return Intent{Binding: Binding{Task: "task1", Attempt: "attempt1", Epoch: "9223372036854775807",
		Run: "10000000-0000-4000-8000-000000000001", Node: "10000000-0000-4000-8000-000000000002",
		Version: "10000000-0000-4000-8000-000000000003", Invocation: "invocation1"},
		Target:   Target{Kind: "MCP", Resource: "resource-version:1", Action: "read", Tool: "read-tool"},
		Deadline: time.Now().Add(20 * time.Second)}
}

func sampleIssue(in Intent) IssueRequest {
	return IssueRequest{Intent: in, AuthorizationRef: "node-authorization", IdempotencyKey: issueKey}
}

func sampleDelegation(in Intent) Delegation {
	return Delegation{Ref: "delegation1", Subject: "WORKFLOW", Binding: in.Binding, Target: in.Target,
		Audience: "gateway-mcp", Expires: in.Deadline.Add(-5 * time.Second), Policy: "policy1"}
}

func sampleExchange(in Intent) ExchangeRequest {
	return ExchangeRequest{Intent: in, Delegation: sampleDelegation(in), IdempotencyKey: exchangeKey}
}

func sampleCredential(in Intent) exchangeReceipt {
	return exchangeReceipt{ID: "credential1", Token: gatewayToken, Type: "Bearer", Audience: "gateway-mcp",
		Expires: in.Deadline.Add(-10 * time.Second), Binding: in.Binding, Target: in.Target}
}

func reply(w http.ResponseWriter, status int, code int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"code": code, "message": "success", "data": data})
}

// 与 Identity 实际公开线规独立构造预期请求，避免客户端和测试共享错误的 DTO 标签。
const expectedBinding = `"binding":{"task_id":"task1","attempt_id":"attempt1",
"run_id":"10000000-0000-4000-8000-000000000001","node_execution_id":"10000000-0000-4000-8000-000000000002",
"execution_epoch":"9223372036854775807","version_id":"10000000-0000-4000-8000-000000000003",
"invocation_id":"invocation1"}`
const expectedTarget = `"target":{"kind":"MCP","resource_version_ref":"resource-version:1",
"action":"read","tool_ref":"read-tool"}`

func checkWire(t *testing.T, pki testPKI, r *http.Request, path, key, token, extra string) {
	t.Helper()
	if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || len(r.TLS.VerifiedChains) == 0 ||
		len(r.TLS.PeerCertificates) != 1 ||
		!bytes.Equal(r.TLS.PeerCertificates[0].Raw, pki.client.Certificate[0]) {
		t.Error("未使用经核验的 Engine TLS 1.3 对端")
	}
	if r.Method != http.MethodPost || r.URL.Path != path || r.URL.RawQuery != "" ||
		r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Accept") != "application/json" ||
		!reflect.DeepEqual(r.Header.Values("Authorization"), []string{"Bearer " + token}) ||
		!reflect.DeepEqual(r.Header.Values("Idempotency-Key"), []string{key}) ||
		len(r.Header.Values("X-Task-Delegation")) != 0 {
		t.Error("路径、阶段身份或原键不符")
	}
	raw, err := io.ReadAll(r.Body)
	var got, want map[string]any
	expected := `{"execution_subject":"WORKFLOW",` + expectedBinding + `,` + expectedTarget + `,` + extra + `}`
	if err != nil || json.Unmarshal(raw, &got) != nil || json.Unmarshal([]byte(expected), &want) != nil ||
		!reflect.DeepEqual(got, want) {
		t.Error("请求包含非契约字段或缺少精确绑定")
	}
}

func TestIssueExchangeContract(t *testing.T) {
	// 即使宿主环境设有代理，也只连接指定测试源。
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	pki, in := makePKI(t), sampleIntent()
	var issues, exchanges atomic.Int32
	s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/v1/identity/runtime-delegations":
			issues.Add(1)
			checkWire(t, pki, r, issuePath, issueKey, string(issueToken),
				`"authorization_ref":"node-authorization"`)
			reply(w, 200, 0, sampleDelegation(in))
		case "/internal/v1/identity/gateway-token-exchanges":
			exchanges.Add(1)
			checkWire(t, pki, r, exchangePath, exchangeKey, string(exchangeToken),
				`"delegation_ref":"delegation1","mode":"EXCHANGE"`)
			reply(w, 200, 0, sampleCredential(in))
		default:
			t.Error("非法路径")
		}
	})
	c := testClient(t, s.URL, pki)
	if c.client.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("独立传输不应继承环境代理")
	}
	// 两次均是宿主显式调用原键，不由客户端重试或续签。
	for i := 0; i < 2; i++ {
		d, err := c.Issue(context.Background(), sampleIssue(in), issueToken)
		if err != nil || d.Ref != "delegation1" || d.Policy != "policy1" ||
			!d.Expires.Equal(sampleDelegation(in).Expires) {
			t.Fatalf("签发失败：%v", err)
		}
		x := sampleExchange(in)
		x.Delegation = d
		out, err := c.Exchange(context.Background(), x, exchangeToken)
		if err != nil || out.ID != "credential1" || out.DelegationRef != d.Ref || out.Type != "Bearer" ||
			out.AccessToken() != gatewayToken || !out.Expires.Equal(sampleCredential(in).Expires) {
			t.Fatalf("兑换失败：%v", err)
		}
	}
	if issues.Load() != 2 || exchanges.Load() != 2 {
		t.Fatal("客户端改变实际命令次数")
	}
}

func TestCredentialDiagnosticsRedacted(t *testing.T) {
	for _, value := range []struct {
		secret string
		value  any
	}{
		{string(issueToken), issueToken},
		{string(exchangeToken), exchangeToken},
		{gatewayToken, Credential{ID: "credential1", token: gatewayToken}},
	} {
		text := fmt.Sprintf("%v %+v %#v", value.value, value.value, value.value)
		if strings.Contains(text, value.secret) {
			t.Fatal("调试输出泄露凭据")
		}
	}
	raw, err := json.Marshal(Credential{token: gatewayToken})
	if err != nil || bytes.Contains(raw, []byte(gatewayToken)) {
		t.Fatal("凭据秘密进入 JSON")
	}
}

func TestInvalidLocalRequest(t *testing.T) {
	pki := makePKI(t)
	var calls atomic.Int32
	s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) { calls.Add(1) })
	c := testClient(t, s.URL, pki)
	for _, tc := range []struct {
		name   string
		mutate func(*IssueRequest)
	}{
		{"缺失授权", func(i *IssueRequest) { i.AuthorizationRef = "" }},
		{"临时非法键", func(i *IssueRequest) { i.IdempotencyKey = "short" }},
		{"非规范纪元", func(i *IssueRequest) { i.Binding.Epoch = "01" }},
		{"纪元溢出", func(i *IssueRequest) { i.Binding.Epoch = "9223372036854775808" }},
		{"纪元为零", func(i *IssueRequest) { i.Binding.Epoch = "0" }},
		{"无调用", func(i *IssueRequest) { i.Binding.Invocation = "" }},
		{"非 UUID", func(i *IssueRequest) { i.Binding.Run = "run" }},
		{"非 MCP", func(i *IssueRequest) { i.Target.Kind = "MODEL" }},
		{"无工具", func(i *IssueRequest) { i.Target.Tool = "" }},
		{"过截止", func(i *IssueRequest) { i.Deadline = time.Now().Add(-time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := sampleIssue(sampleIntent())
			tc.mutate(&i)
			out, err := c.Issue(context.Background(), i, issueToken)
			if !errors.Is(err, ErrInput) || out != (Delegation{}) {
				t.Fatal("非法本地签发请求未拒绝")
			}
		})
	}
	for _, tc := range []struct {
		name   string
		mutate func(*ExchangeRequest)
	}{
		{"错原纪元", func(i *ExchangeRequest) { i.Delegation.Binding.Epoch = "1" }},
		{"错原工具", func(i *ExchangeRequest) { i.Delegation.Target.Tool = "other" }},
		{"错原调用", func(i *ExchangeRequest) { i.Delegation.Binding.Invocation = "other" }},
		{"错受众", func(i *ExchangeRequest) { i.Delegation.Audience = "other" }},
		{"非 WORKFLOW", func(i *ExchangeRequest) { i.Delegation.Subject = "WORKER" }},
		{"无原委托", func(i *ExchangeRequest) { i.Delegation.Ref = "" }},
		{"旧委托", func(i *ExchangeRequest) { i.Delegation.Expires = time.Now().Add(-time.Second) }},
		{"超业务截止", func(i *ExchangeRequest) { i.Delegation.Expires = i.Deadline.Add(time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := sampleExchange(sampleIntent())
			tc.mutate(&i)
			out, err := c.Exchange(context.Background(), i, exchangeToken)
			if !errors.Is(err, ErrNotCurrent) || out != (Credential{}) {
				t.Fatal("错绑原委托未拒绝")
			}
		})
	}
	for _, token := range []string{"", "invalid token", "header\r\ninjection", strings.Repeat("a", 8193)} {
		_, err := c.Issue(context.Background(), sampleIssue(sampleIntent()), IssueBearer(token))
		if !errors.Is(err, ErrUnavailable) {
			t.Fatal("非法阶段令牌未拒绝")
		}
		_, err = c.Exchange(context.Background(), sampleExchange(sampleIntent()), ExchangeBearer(token))
		if !errors.Is(err, ErrUnavailable) {
			t.Fatal("非法阶段令牌未拒绝")
		}
	}
	if calls.Load() != 0 {
		t.Fatal("非法请求到达远端")
	}
}
