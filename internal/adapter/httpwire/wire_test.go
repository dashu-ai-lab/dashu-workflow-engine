package httpwire_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/adapter/httpwire"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

func TestStrictDecodeAndLimits(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		ctype   string
		wantErr bool
	}{
		{"合法 JSON", `{"a":1}`, "application/json", false},
		{"缺 Content-Type", `{"a":1}`, "text/plain", true},
		{"未知字段", `{"a":1,"unknown":2}`, "application/json", true},
		{"多段 JSON", `{"a":1}{"a":2}`, "application/json", true},
		{"超长正文", `{"a":"` + strings.Repeat("x", 33*1024) + `"}`, "application/json", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			request.Header.Set("Content-Type", tc.ctype)
			var dst struct {
				A int `json:"a"`
			}
			err := httpwire.DecodeStrict(request, &dst)
			if (err != nil) != tc.wantErr {
				t.Fatalf("期望错误=%v，得到 %v", tc.wantErr, err)
			}
		})
	}
}

func TestHeaderAndValidationRules(t *testing.T) {
	t.Run("非法追踪上下文重建", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/", nil)
		request.Header.Set("traceparent", "invalid")
		ctx := httpwire.Prepare(recorder, request)
		if ctx.RequestID == "" || ctx.TraceParent != "" ||
			recorder.Header().Get("X-Request-ID") != ctx.RequestID {
			t.Fatal("应重建追踪上下文并生成请求标识")
		}
	})
	t.Run("分页上限不回落默认值", func(t *testing.T) {
		if limit, err := httpwire.ParseLimit(""); err != nil || limit != 50 {
			t.Fatal("默认分页应为 50")
		}
		if _, err := httpwire.ParseLimit("101"); err == nil {
			t.Fatal("limit 超过 100 应被拒绝")
		}
	})
	t.Run("占位符与超长游标", func(t *testing.T) {
		if httpwire.ValidateCursor("UNAVAILABLE") == nil ||
			httpwire.ValidateCursor(strings.Repeat("x", 385)) == nil {
			t.Fatal("占位符与超长游标必须拒绝")
		}
	})
	t.Run("强校验形态", func(t *testing.T) {
		if httpwire.ValidateDigest("latest") == nil || httpwire.ValidateTime("2026-12-31T08:00:00+08:00") == nil ||
			httpwire.ValidateDecimal("1e3") == nil || httpwire.ValidateRef("bad ref") == nil {
			t.Fatal("摘要、时间、纪元与 Ref 必须严格校验")
		}
	})
}

func TestErrorEnvelopeCarriesCodeAndMessage(t *testing.T) {
	recorder := httptest.NewRecorder()
	httpwire.WriteError(recorder, specconst.CodeBadRequest)
	if recorder.Code != 400 || !strings.Contains(recorder.Body.String(), `"code":400001`) ||
		!strings.Contains(recorder.Body.String(), `"message"`) ||
		!strings.Contains(recorder.Body.String(), `"data":null`) {
		t.Fatalf("带码错误形态不合法: %s", recorder.Body.String())
	}
}
