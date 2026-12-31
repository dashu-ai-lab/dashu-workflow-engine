package httpapi

import (
	"context"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// w1Operation 只取路由门禁所需字段；完整请求和成功、异常响应仍由 HTTP 实库场景覆盖。
type w1Operation struct {
	ID        string         `yaml:"operationId"`
	Responses map[string]any `yaml:"responses"`
}

type recordingAuthority struct {
	HTTPAuthority
	action   string
	audience string
}

func (a *recordingAuthority) Authenticate(_ context.Context, _, audience, action string) (WorkloadPrincipal, error) {
	a.action, a.audience = action, audience
	return WorkloadPrincipal{}, ErrAuthenticationExpired
}

func TestW1ContractRoutesAndAuthentication(t *testing.T) {
	raw, err := os.ReadFile("../../../openapi.workflow-engine.v1.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Paths map[string]map[string]yaml.Node `yaml:"paths"`
	}
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	// 独立列出 Engine 分册 §2.1–2.9，避免 OpenAPI 与实现同时漂移时测试仍通过。
	cases := []struct{ method, path, action, success string }{
		{"POST", "/internal/v1/workflow-runs", "startWorkflowRun", "202"},
		{"GET", "/internal/v1/workflow-runs/{run_id}", "getWorkflowRun", "200"},
		{"GET", "/internal/v1/workflow-runs/{run_id}/events", "listWorkflowRunEvents", "200"},
		{"GET", "/internal/v1/workflow-runs/{run_id}/node-executions", "listWorkflowNodeExecutions", "200"},
		{"POST", "/internal/v1/workflow-runs/{run_id}/cancellations", "cancelWorkflowRun", "202"},
		{"POST", "/internal/v1/workflow-runs/{run_id}/resumptions", "resumeWorkflowRun", "202"},
		{"GET", "/internal/v1/workflow-run-operations/{operation_id}", "getWorkflowRunOperation", "200"},
		{"GET", "/internal/v1/workflow-node-capabilities", "listWorkflowNodeCapabilities", "200"},
		{"POST", "/internal/v1/workflow-node-proof-verifications", "verifyWorkflowNodeProof", "200"},
	}
	if len(spec.Paths) != len(cases) {
		t.Fatalf("W1 路径有 %d 条，分册要求 %d 条", len(spec.Paths), len(cases))
	}
	for _, tc := range cases {
		t.Run(tc.action, func(t *testing.T) {
			operations := spec.Paths[tc.path]
			method := strings.ToLower(tc.method)
			entry, found := operations[method]
			var op w1Operation
			if !found || entry.Decode(&op) != nil || op.ID != tc.action ||
				op.Responses[tc.success] == nil || op.Responses["default"] == nil {
				t.Fatalf("W1 线规与分册不同：%s %s，操作=%s", tc.method, tc.path, op.ID)
			}
			if tc.action == "cancelWorkflowRun" && op.Responses["200"] == nil {
				t.Fatal("取消接口必须登记 NOOP 成功响应")
			}
			for key := range operations {
				if key != method && key != "parameters" {
					t.Fatalf("%s 存在未登记的路径项：%s", tc.path, key)
				}
			}
			replacer := strings.NewReplacer("{run_id}", "test-run", "{operation_id}", "test-operation")
			assertW1RouteAuthentication(t, tc.method, replacer.Replace(tc.path), tc.action)
		})
	}
}

func assertW1RouteAuthentication(t *testing.T, method, path, action string) {
	t.Helper()
	var steps []string
	ports := startTestPorts(t, &steps, false)
	auth := &recordingAuthority{}
	ports.Auth = auth
	api, err := New(ports, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	handler := api.Routes()
	for _, tc := range []struct {
		name, bearer, wantAction string
		code                     int
	}{
		{"凭据缺失", "", "", 401001},
		{"确认过期", "Bearer test", action, 401002},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(method, path, nil)
			r.Header.Set("X-Request-ID", "test-request")
			if tc.bearer != "" {
				r.Header.Set("Authorization", tc.bearer)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			assertHTTPResponse(t, w, 401, tc.code)
			if w.Header().Get("WWW-Authenticate") != "Bearer" || auth.action != tc.wantAction ||
				tc.wantAction != "" && auth.audience != "workflow-engine" {
				t.Fatalf("鉴权挑战、动作或受众与分册不一致：%s / %s", auth.action, auth.audience)
			}
		})
	}
}
