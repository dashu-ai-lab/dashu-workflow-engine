package definitionhttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/domain"
)

const (
	workflow = "71f46dc1-e024-43ed-acfb-c5b13f905507"
	version  = "b397b775-e94e-4831-b50f-f5b4597d3f7c"
)

// fixture 使用 Definition 的最小封存投影，不需要真实员工、租户、令牌或发布环境。
func fixture(t *testing.T, purpose string) (application.Dispatch, string) {
	t.Helper()
	dsl := `{"workflow_id":"` + workflow + `","schema_version":"1.0","inputs":{},"outputs":{},"policy":{},` +
		`"nodes":[{"id":"start","type":"start","node_version":"1"},` +
		`{"id":"end","type":"end","node_version":"1"}],"edges":[{"source":"start","target":"end"}]}`
	manifest := `[]`
	digest, err := domain.CanonicalDigest(json.RawMessage(dsl))
	if err != nil {
		t.Fatal(err)
	}
	dependency, err := domain.CanonicalDigest(json.RawMessage(manifest))
	if err != nil {
		t.Fatal(err)
	}
	d := application.Dispatch{Purpose: purpose, GrantRef: "test-grant", Binding: application.Binding{
		WorkflowID: workflow, VersionID: version, DefinitionDigest: digest, ManifestDigest: dependency,
	}}
	sealed := purpose
	if sealed == "RELEASE" {
		sealed = "RELEASE_CANDIDATE"
	}
	body := fmt.Sprintf(`{"code":0,"message":"success","data":{"workflow_id":%q,"version_id":%q,`+
		`"purpose":%q,"definition_digest":%q,"manifest_digest":%q,"version_no":"1",`+
		`"source_revision":"2","created_at":"2026-12-22T08:00:00Z","dsl":%s,"dependency_manifest":%s,`+
		`"engine_compatibility":{"dsl_schema_version":"1.0","engine_contract_major":"1",`+
		`"node_registry_revision":"test-only"}}}`, workflow, version, sealed, digest, dependency, dsl, manifest)
	return d, body
}

func testAccess(_ context.Context, d application.Dispatch) (string, string, error) {
	return "test-engine", d.GrantRef, nil
}

func TestVersionRead(t *testing.T) {
	cases := []struct {
		name, purpose string
		status        int
		edit          func(string) string
		want          error
	}{
		{name: "调试版", purpose: "DEBUG", status: 200},
		{name: "发布候选", purpose: "RELEASE", status: 200},
		{name: "撤权或不存在", purpose: "DEBUG", status: 404, want: application.ErrSnapshot},
		{name: "权威故障", purpose: "DEBUG", status: 503, want: application.ErrAuthorityUnavailable},
		{"封存用途错配", "RELEASE", 200, replace(`"purpose":"RELEASE_CANDIDATE"`, `"purpose":"DEBUG"`),
			application.ErrSnapshot},
		{"版本错配", "DEBUG", 200, replace(version, workflow), application.ErrSnapshot},
		{"定义漂移", "DEBUG", 200, replace(`"target":"end"`, `"target":"start"`), application.ErrSnapshot},
		{"清单漂移", "DEBUG", 200, replace(`"dependency_manifest":[]`, `"dependency_manifest":[{}]`),
			application.ErrSnapshot},
		{"接口大版本不支持", "DEBUG", 200,
			replace(`"engine_contract_major":"1"`, `"engine_contract_major":"2"`), application.ErrSnapshot},
		{"缺少成功码", "DEBUG", 200, replace(`"code":0,`, ``), application.ErrAuthorityUnavailable},
		{"响应超限", "DEBUG", 200, func(raw string) string { return raw + strings.Repeat(" ", maxReply) },
			application.ErrAuthorityUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, body := fixture(t, tc.purpose)
			if tc.edit != nil {
				body = tc.edit(body)
			}
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wantPath := versionBase + workflow + "/versions/" + version
				correctTarget := r.Method == http.MethodGet && r.URL.Path == wantPath
				bearer := r.Header.Get("Authorization")
				grant := r.Header.Get("X-Workflow-Dispatch-Grant")
				if !correctTarget || r.URL.RawQuery != "" ||
					bearer != "Bearer test-engine" || grant != d.GrantRef {
					t.Error("固定版本坐标或两类凭据没有正确发送")
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, body)
			}))
			defer s.Close()
			client, err := New(s.URL, s.Client().Transport, testAccess)
			if err != nil {
				t.Fatal(err)
			}
			v, err := client.LoadVersion(context.Background(), d)
			if !errors.Is(err, tc.want) {
				t.Fatalf("错误分类：got %v, want %v", err, tc.want)
			}
			if err == nil {
				if _, err := domain.Compile(v, d.Binding, d.Purpose); err != nil {
					t.Fatalf("封存快照不能编译：%v", err)
				}
			}
		})
	}
}

func replace(old, new string) func(string) string {
	return func(raw string) string { return strings.Replace(raw, old, new, 1) }
}

func TestRequestIsConfinedToVersionEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name, grant string
		want        error
		requests    int32
	}{
		{"跳转不跟随", "test-grant", application.ErrAuthorityUnavailable, 1},
		{"非法派发授权不发请求", "wrong,grant", application.ErrAuthorityUnavailable, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.URL.Path != "/destination" {
					http.Redirect(w, r, "/destination", http.StatusTemporaryRedirect)
				}
			}))
			defer s.Close()
			client, err := New(s.URL, s.Client().Transport, testAccess)
			if err != nil {
				t.Fatal(err)
			}
			d, _ := fixture(t, "DEBUG")
			d.GrantRef = tc.grant
			if _, err = client.LoadVersion(context.Background(), d); !errors.Is(err, tc.want) {
				t.Fatalf("错误分类：got %v, want %v", err, tc.want)
			}
			if n := requests.Load(); n != tc.requests {
				t.Fatalf("实际请求数 %d，预期 %d", n, tc.requests)
			}
		})
	}
}
