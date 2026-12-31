package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"dashu-ai/workflow-engine/internal/adapter/httpwire"
	"dashu-ai/workflow-engine/internal/application"
)

// 此测试只走写端点，不容许请求转入运行查询；需要读取的场景由实库契约测试覆盖。
type unusedReader struct{ application.RunQueryStore }

type startAuthority struct {
	steps *[]string
	deny  bool
}

func (a startAuthority) Authenticate(ctx context.Context, _, audience, action string) (WorkloadPrincipal, error) {
	*a.steps = append(*a.steps, "authenticate")
	m, ok := httpwire.MetadataFromContext(ctx)
	if !ok || m.RequestID != "test-request" || audience != "workflow-engine" || action != "startWorkflowRun" {
		return WorkloadPrincipal{}, ErrAuthentication
	}
	return WorkloadPrincipal{CallerRef: "governance", TenantID: "tenant", EnvironmentRef: "env"}, nil
}

func (a startAuthority) Authorize(_ context.Context, _ WorkloadPrincipal, x HTTPAccess) (HTTPVisibility, error) {
	*a.steps = append(*a.steps, "authorize")
	if a.deny || x.TaskID != "task" || x.AttemptID != "attempt" || x.Action != "startWorkflowRun" {
		return HTTPVisibility{}, ErrPermission
	}
	return HTTPVisibility{}, nil
}

func TestStartEndpointPortOrder(t *testing.T) {
	const body = `{"task_id":"task","attempt_id":"attempt","workflow_id":"flow","version_id":"version",` +
		`"definition_digest":"value","manifest_digest":"value","input_snapshot_ref":"input",` +
		`"deadline_at":"2026-12-25T00:00:00Z","purpose":"DEBUG","dispatch_grant_ref":"grant"}`
	for _, tc := range []struct {
		name, token, body string
		deny              bool
		status, code      int
		steps             []string
	}{
		{"无凭据不解析正文", "", `!`, false, 401, 401001, nil},
		{"先认证再解析", "test", `!`, false, 400, 400001, []string{"authenticate"}},
		{"撤权不发命令", "test", body, true,
			403, 403001, []string{"authenticate", "validate", "authorize"}},
		{"权限与预校验均通过后提交", "test", body, false,
			202, 0, []string{"authenticate", "validate", "authorize", "start"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var steps []string
			ports := startTestPorts(t, &steps, tc.deny)
			a, err := New(ports, make([]byte, 32))
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest("POST", "/internal/v1/workflow-runs", strings.NewReader(tc.body))
			r.Header.Set("X-Request-ID", "test-request")
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Idempotency-Key", "test-key")
			if tc.token != "" {
				r.Header.Set("Authorization", "Bearer "+tc.token)
			}
			w := httptest.NewRecorder()
			a.Routes().ServeHTTP(w, r)
			assertHTTPResponse(t, w, tc.status, tc.code)
			if !reflect.DeepEqual(steps, tc.steps) {
				t.Fatalf("端口调用顺序 = %v，期望 %v", steps, tc.steps)
			}
		})
	}
}

func startTestPorts(t *testing.T, steps *[]string, deny bool) Ports {
	t.Helper()
	return Ports{
		Reader: unusedReader{}, Auth: startAuthority{steps: steps, deny: deny},
		Start: func(
			_ context.Context, caller, _ string, d application.Dispatch,
		) (application.StartReceipt, error) {
			*steps = append(*steps, "start")
			if caller != "governance" || d.TenantID != "tenant" || d.EnvironmentRef != "env" {
				t.Fatal("派发未使用经验证身份的作用域")
			}
			return application.StartReceipt{OperationID: "operation"}, nil
		},
		Cancel: func(
			context.Context, string, string, application.CancelRequest,
		) (application.CommandReceipt, error) {
			return application.CommandReceipt{}, errors.New("unexpected cancel")
		},
		Resume: func(
			context.Context, string, string, application.ResumeRequest,
		) (application.CommandReceipt, error) {
			return application.CommandReceipt{}, errors.New("unexpected resume")
		},
		Verify: func(context.Context, application.NodeProofRequest) (application.NodeProof, error) {
			return application.NodeProof{}, errors.New("unexpected verify")
		},
		ValidStart: func(_, _ string, _ application.Dispatch) bool {
			*steps = append(*steps, "validate")
			return true
		},
		NormalizeResume: func(*application.ResumeRequest) bool { return false },
		ValidProof:      func(application.NodeProofRequest) bool { return false },
		NormalizeUUID:   func(s string) string { return s },
		StorageReady:    func(context.Context) error { return nil },
	}
}

func TestReadinessPortOrder(t *testing.T) {
	for _, tc := range []struct {
		name          string
		storageDown   bool
		authorityDown bool
		status, code  int
		steps         []string
	}{
		{"存储失败不再探测权威", true, false, 503, 503001, []string{"storage"}},
		{"权威失败独立归类", false, true, 503, 503002, []string{"storage", "authority"}},
		{"全部就绪", false, false, 200, 0, []string{"storage", "authority"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var steps []string
			ports := startTestPorts(t, &steps, false)
			ports.StorageReady = readyTestProbe(&steps, "storage", tc.storageDown)
			ports.AuthorityReady = readyTestProbe(&steps, "authority", tc.authorityDown)
			a, err := New(ports, make([]byte, 32))
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			a.Routes().ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
			assertHTTPResponse(t, w, tc.status, tc.code)
			leaked := strings.Contains(w.Body.String(), "private diagnostic")
			if !reflect.DeepEqual(steps, tc.steps) || leaked {
				t.Fatalf("探针顺序或错误裁剪不符合契约：%v", steps)
			}
		})
	}
}

func readyTestProbe(steps *[]string, name string, down bool) func(context.Context) error {
	return func(context.Context) error {
		*steps = append(*steps, name)
		if down {
			return errors.New("private diagnostic")
		}
		return nil
	}
}

func assertHTTPResponse(t *testing.T, w *httptest.ResponseRecorder, status, code int) {
	t.Helper()
	var envelope struct{ Code int }
	if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil || w.Code != status || envelope.Code != code {
		t.Fatalf("HTTP 状态/错误码 = %d/%d，期望 %d/%d；解码错误 %v", w.Code, envelope.Code, status, code, err)
	}
	if status == 202 && w.Header().Get("Location") != "/internal/v1/workflow-run-operations/operation" {
		t.Fatal("受理回执缺少原查询位置")
	}
}
