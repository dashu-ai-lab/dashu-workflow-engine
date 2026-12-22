package httpwire

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBodyJSON(t *testing.T) {
	const raw = `{"ref":"value"}`
	for _, tc := range []struct {
		name string
		raw  string
		want error
	}{
		{"有效正文", raw, nil},
		{"恰好 32 KiB", raw + strings.Repeat(" ", (32<<10)-len(raw)), nil},
		{"超过 32 KiB", raw + strings.Repeat(" ", (32<<10)-len(raw)+1), ErrContent},
		{"不折叠字段大小写", `{"REF":"value"}`, ErrContent},
		{"重复字段", `{"ref":"value","ref":"value"}`, ErrContent},
		{"空可选引用", `{"ref":"value","optional":""}`, ErrContent},
		{"显式空值", `{"ref":null}`, ErrContent},
		{"额外值", raw + ` {}`, ErrContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/", strings.NewReader(tc.raw))
			r.Header.Set("Content-Type", "application/json; charset=utf-8")
			var out struct {
				Ref      string `json:"ref"`
				Optional string `json:"optional,omitempty"`
			}
			if err := BodyJSON(httptest.NewRecorder(), r, &out); !errors.Is(err, tc.want) {
				t.Fatalf("协议正文结果 = %v，期望 %v", err, tc.want)
			}
			if tc.want == nil && out.Ref != "value" {
				t.Fatal("有效正文未传给 DTO")
			}
		})
	}
}

func TestPage(t *testing.T) {
	for _, tc := range []struct {
		name, query  string
		limit        int
		cursor, node string
	}{
		{"缺省", "", 50, "", ""},
		{"边界与筛选", "limit=100&node_id=node1&cursor=opaque", 100, "opaque", "node1"},
		{"大于上限", "limit=101", 0, "", ""},
		{"非规范数字", "limit=01", 0, "", ""},
		{"重复筛选", "node_id=x&node_id=y", 0, "", ""},
		{"错误转义", "node_id=%ZZ", 0, "", ""},
		{"未知参数", "other=y", 0, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/?"+tc.query, nil)
			limit, cursor, node, err := Page(r, "node_id")
			if tc.limit == 0 {
				if !errors.Is(err, ErrQuery) {
					t.Fatalf("非法查询未归类：%v", err)
				}
				return
			}
			if err != nil || limit != tc.limit || cursor != tc.cursor || node != tc.node {
				t.Fatalf("查询结果不符合契约：%d %q %q %v", limit, cursor, node, err)
			}
		})
	}
}

func TestPrepareHeaders(t *testing.T) {
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	for _, tc := range []struct {
		name, requestID, state, wantID, wantState string
		parents                                   []string
		inherit                                   bool
	}{
		{"合法父头", "id", "vendor=opaque", "id", "vendor=opaque", []string{parent}, true},
		{"重复状态键", "id", "vendor=a,vendor=b", "id", "", []string{parent}, true},
		{"多值父头", "bad id", "vendor=opaque", "generated-id", "", []string{parent, parent}, false},
		{"没有父头", "", "vendor=opaque", "generated-id", "", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/", nil)
			r.Header.Set("X-Request-ID", tc.requestID)
			r.Header.Set("tracestate", tc.state)
			for _, value := range tc.parents {
				r.Header.Add("traceparent", value)
			}
			w := httptest.NewRecorder()
			if !PrepareHeaders(w, r, func() (string, error) { return "generated-id", nil }) {
				t.Fatal("请求头规范化失败")
			}
			m, ok := MetadataFromContext(WithRequestMetadata(r))
			h := w.Header()
			if !ok || m.RequestID != tc.wantID || m.TraceState != tc.wantState ||
				h.Get("X-Request-ID") != m.RequestID || h.Get("traceparent") != m.TraceParent {
				t.Fatal("请求上下文或响应头未保留规范化字段")
			}
			if h.Get("Cache-Control") != "no-store" || h.Get("X-Content-Type-Options") != "nosniff" {
				t.Fatal("缺少缓存或内容嗅探响应头约束")
			}
			got := strings.Split(m.TraceParent, "-")
			if len(got) != 4 || !validTraceHex(got[1], 32, true) || !validTraceHex(got[2], 16, true) {
				t.Fatal("未生成有效子跨度")
			}
			inherited := got[1] == strings.Split(parent, "-")[1] && got[3] == "01"
			if inherited != tc.inherit {
				t.Fatal("追踪继承结果与原头有效性不符")
			}
		})
	}
	if _, ok := MetadataFromContext(context.Background()); ok {
		t.Fatal("后台上下文不应含 HTTP 追踪")
	}
}
