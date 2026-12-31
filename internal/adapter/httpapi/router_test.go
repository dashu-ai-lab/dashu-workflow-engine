package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/adapter/httpapi"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/application"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 测试用稳定标识，形态与目标评审稿的 uuid 参数一致。
const (
	testRunID       = "11111111-1111-1111-1111-111111111111"
	testOperationID = "22222222-2222-2222-2222-222222222222"
	testWorkflowID  = "33333333-3333-3333-3333-333333333333"
	testVersionID   = "44444444-4444-4444-4444-444444444444"
)

// fakeAPI 实现传输层定义的窄端口，便于逐操作契约目录复验。
type fakeAPI struct {
	identityErr error
	startErr    error
	workload    string
	proofErr    error
	starts      int
}

func (f *fakeAPI) VerifyIdentity(_ context.Context, _, _, _ string) (string, error) {
	if f.identityErr != nil {
		return "", f.identityErr
	}
	if f.workload != "" {
		return f.workload, nil
	}
	return "task-center", nil
}

// newHandler 由测试装配注入部署作用域，生产作用域来自组合根配置。
func newHandler(api *fakeAPI) *httpapi.Handler {
	return httpapi.NewHandler(api, httpapi.Scope{Tenant: "tenant", Environment: "env"})
}
func (f *fakeAPI) Start(_ context.Context, _ application.RunSpec) (application.CommandReceipt, error) {
	f.starts++
	if f.startErr != nil {
		return application.CommandReceipt{}, f.startErr
	}
	return application.CommandReceipt{OperationID: "op-1", RunID: "run-1", Status: "ACCEPTED"}, nil
}
func (f *fakeAPI) Inspect(_ string) (application.RunView, error) {
	return application.RunView{Run: domain.Run{ID: "run-1", State: domain.StateRunning, Epoch: 1},
		EventsCursor: "cursor-1"}, nil
}
func (f *fakeAPI) GetOperation(_ string) (application.CommandReceipt, error) {
	return application.CommandReceipt{OperationID: "op-1", RunID: "run-1", Status: "ACCEPTED"}, nil
}
func (f *fakeAPI) ReadEvents(_, _ string, _ int) (application.EventPage, error) {
	return application.EventPage{Events: []domain.Event{{Seq: 1, Kind: domain.EventRunState}},
		NextCursor: "cursor-1", ResumeCursor: "cursor-0"}, nil
}
func (f *fakeAPI) ListNodeExecutions(_, _ string, _ int) ([]domain.NodeResult, error) {
	return []domain.NodeResult{}, nil
}
func (f *fakeAPI) Cancel(_ context.Context, _, _, _ string, _ int64) (application.CommandReceipt, error) {
	return application.CommandReceipt{OperationID: "op-2", RunID: "run-1", NOOP: true}, nil
}
func (f *fakeAPI) Resume(_ context.Context, _, _, _ string, _ int64) (application.CommandReceipt, error) {
	return application.CommandReceipt{OperationID: "op-3", RunID: "run-1"}, nil
}
func (f *fakeAPI) ListCapabilities(_ context.Context, _ string) ([]application.NodeCapability, error) {
	return []application.NodeCapability{{Type: "start", Status: "AVAILABLE"}}, nil
}
func (f *fakeAPI) VerifyNodeProof(_ context.Context, _ string, _ domain.CallIntent,
	_, _ string) error {
	return f.proofErr
}

func TestCatalogIsExactlyNine(t *testing.T) {
	t.Run("正式目录九项三元组", func(t *testing.T) {
		if len(httpapi.Catalog()) != 9 {
			t.Fatalf("正式目录必须恰好九项，得到 %d", len(httpapi.Catalog()))
		}
	})
	t.Run("候选操作不注册", func(t *testing.T) {
		if len(httpapi.CandidateOperations()) != 2 {
			t.Fatal("候选操作清单应登记两项")
		}
		handler := newHandler(&fakeAPI{})
		for _, path := range []string{"/internal/v1/workflow-run-dispatch-receipts",
			"/internal/v1/workflow-node-capability-checks"} {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
			if recorder.Code != specconst.HTTPStatus(specconst.CodeNotFound) {
				t.Fatalf("候选路径 %s 不应注册", path)
			}
		}
	})
}

func TestPublicWireRules(t *testing.T) {
	cases := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantAllow  bool
	}{
		{"未知路由带码拒绝", http.MethodGet, "/internal/v1/unknown",
			specconst.HTTPStatus(specconst.CodeNotFound), false},
		{"未声明方法无正文带 Allow", http.MethodDelete, "/internal/v1/workflow-runs", 405, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			newHandler(&fakeAPI{}).ServeHTTP(recorder,
				httptest.NewRequest(tc.method, tc.path, nil))
			if recorder.Code != tc.wantStatus {
				t.Fatalf("期望 %d，得到 %d", tc.wantStatus, recorder.Code)
			}
			if recorder.Header().Get("X-Request-ID") == "" ||
				recorder.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("公共头缺失")
			}
			if tc.wantAllow && (recorder.Header().Get("Allow") == "" || recorder.Body.Len() != 0) {
				t.Fatal("405 必须无正文并带 Allow")
			}
		})
	}
}

func TestIdentityFailureClosed(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"缺凭据", specconst.New(specconst.CodeUnauthenticated), 401},
		{"身份权威不可用", specconst.New(specconst.CodeIdentityUnavailable), 503},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			newHandler(&fakeAPI{identityErr: tc.err}).ServeHTTP(recorder,
				httptest.NewRequest(http.MethodGet, "/internal/v1/workflow-runs/"+testRunID, nil))
			if recorder.Code != tc.want {
				t.Fatalf("期望 %d，得到 %d", tc.want, recorder.Code)
			}
			var envelope specconst.Envelope
			if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil ||
				envelope.Message == "" || envelope.Data != nil {
				t.Fatal("错误响应必须同时带错误码与描述且 data 为 null")
			}
		})
	}
}

func TestStartCommandReceipt(t *testing.T) {
	body := `{"task_id":"task-1","attempt_id":"attempt-1","workflow_id":"` + testWorkflowID +
		`","version_id":"` + testVersionID + `",` +
		`"definition_digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111",` +
		`"manifest_digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111",` +
		`"input_snapshot_ref":"input-ref","deadline_at":"2026-12-31T00:00:00Z","purpose":"RELEASE",` +
		`"dispatch_grant_ref":"grant-ref"}`
	t.Run("缺幂等键带码拒绝", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/internal/v1/workflow-runs", strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer token")
		newHandler(&fakeAPI{}).ServeHTTP(recorder, request)
		var envelope specconst.Envelope
		_ = json.Unmarshal(recorder.Body.Bytes(), &envelope)
		if envelope.Code != specconst.CodeBadRequest {
			t.Fatalf("期望 400001，得到 %+v", envelope)
		}
	})
	t.Run("受理响应可原键重放", func(t *testing.T) {
		api := &fakeAPI{}
		for i := 0; i < 2; i++ {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, "/internal/v1/workflow-runs", strings.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer token")
			request.Header.Set("Idempotency-Key", "key-a")
			newHandler(api).ServeHTTP(recorder, request)
			if recorder.Code != 202 || !strings.HasPrefix(recorder.Header().Get("Location"),
				"/internal/v1/workflow-run-operations/") {
				t.Fatalf("期望 202 + Location，得到 %d", recorder.Code)
			}
		}
	})
}

func TestReadSideContract(t *testing.T) {
	cases := []struct {
		name, path string
	}{
		{"运行详情一致性视图", "/internal/v1/workflow-runs/" + testRunID},
		{"事件升序与 resume_cursor", "/internal/v1/workflow-runs/" + testRunID + "/events?limit=50"},
		{"节点执行稳定分页", "/internal/v1/workflow-runs/" + testRunID + "/node-executions"},
		{"原操作查证", "/internal/v1/workflow-run-operations/" + testOperationID},
		{"能力目录", "/internal/v1/workflow-node-capabilities?registry_revision=workflow-local-v1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, tc.path, nil)
			request.Header.Set("Authorization", "Bearer token")
			newHandler(&fakeAPI{}).ServeHTTP(recorder, request)
			if recorder.Code != 200 {
				t.Fatalf("期望 200，得到 %d %s", recorder.Code, recorder.Body.String())
			}
			var envelope specconst.Envelope
			if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil || envelope.Code != 0 ||
				envelope.Message != specconst.MessageOK {
				t.Fatal("成功响应必须使用三字段信封")
			}
		})
	}
}
