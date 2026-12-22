package governancehttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"kaiwu-ai/workflow-engine/internal/application"
)

func sampleDispatch(now time.Time) application.Dispatch {
	digest := "sha256:" + strings.Repeat("a", 64)
	return application.Dispatch{TenantID: "tenant", EnvironmentRef: "test", TaskID: "task", AttemptID: "attempt",
		GrantRef: "grant", InputRef: "input", BudgetRef: "budget", Purpose: "DEBUG",
		Deadline: now.Add(time.Minute),
		Binding: application.Binding{WorkflowID: "10000000-0000-4000-8000-000000000001",
			VersionID:        "10000000-0000-4000-8000-000000000002",
			DefinitionDigest: digest, ManifestDigest: digest}}
}

func TestDispatchClientEvidence(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	d := sampleDispatch(now)
	for _, tc := range []struct {
		name, variant string
		status        int
		want          error
	}{
		{"精确回显", "ok", 200, nil}, {"错任务", "task", 200, application.ErrAuthorityUnavailable},
		{"错尝试", "attempt", 200, application.ErrAuthorityUnavailable},
		{"错截止", "deadline", 200, application.ErrAuthorityUnavailable},
		{"旧策略证据", "old", 200, application.ErrAuthorityUnavailable},
		{"已过期", "expired", 200, application.ErrPermission},
		{"重复错误码", "duplicate", 200, application.ErrAuthorityUnavailable},
		{"在线撤权", "denied", 403, application.ErrPermission},
		{"远端故障", "down", 503, application.ErrAuthorityUnavailable},
		{"禁止跳转", "redirect", 307, application.ErrAuthorityUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				checkDispatchWire(t, r, d)
				writeDispatchReply(w, d, now, tc.variant, tc.status)
			}))
			defer server.Close()
			token := func(_ context.Context, got application.Dispatch) (string, error) {
				if got.TenantID != d.TenantID || got.EnvironmentRef != d.EnvironmentRef {
					t.Fatal("凭据请求作用域错误")
				}
				return "engine-test", nil
			}
			client, err := NewDispatch(server.URL, server.Client().Transport, token)
			if err != nil {
				t.Fatal(err)
			}
			client.now = func() time.Time { return now }
			if err := client.AuthorizeDispatch(context.Background(), d); !errors.Is(err, tc.want) {
				t.Fatalf("got %v; want %v", err, tc.want)
			}
		})
	}
}

func checkDispatchWire(t *testing.T, r *http.Request, d application.Dispatch) {
	t.Helper()
	var got dispatchWire
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if r.Method != http.MethodPost || r.URL.Path != dispatchPath || r.URL.RawQuery != "" ||
		r.Header.Get("Authorization") != "Bearer engine-test" || r.Header.Get("Idempotency-Key") != "" ||
		decoder.Decode(&got) != nil || got.Phase != "DISPATCH" || got.Grant != d.GrantRef ||
		got.Task != d.TaskID || got.Attempt != d.AttemptID ||
		got.Input != d.InputRef || got.Budget != d.BudgetRef ||
		got.Workflow != d.Binding.WorkflowID || got.Version != d.Binding.VersionID ||
		got.Definition != d.Binding.DefinitionDigest || got.Manifest != d.Binding.ManifestDigest ||
		got.Purpose != d.Purpose || !got.Deadline.Equal(d.Deadline) {
		t.Error("启动请求未精确绑定或包含非契约字段")
	}
}

func writeDispatchReply(w http.ResponseWriter, d application.Dispatch, now time.Time, variant string, status int) {
	e := dispatchEvidence{Grant: d.GrantRef, Task: d.TaskID, Attempt: d.AttemptID, Policy: "policy",
		CheckedAt: now, ExpiresAt: now.Add(time.Minute), Deadline: d.Deadline}
	switch variant {
	case "task":
		e.Task = "other"
	case "attempt":
		e.Attempt = "other"
	case "deadline":
		e.Deadline = e.Deadline.Add(time.Second)
	case "old":
		e.CheckedAt = now.Add(-time.Minute)
	case "expired":
		e.CheckedAt, e.ExpiresAt = now.Add(-time.Second), now
	case "redirect":
		w.Header().Set("Location", "/must-not-follow")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if variant == "duplicate" {
		_, _ = w.Write([]byte(`{"code":1,"code":0,"data":{}}`))
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": e})
}
