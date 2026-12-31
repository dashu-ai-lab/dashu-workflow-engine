package httpwire

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"regexp"
	"strings"

	"dashu-ai/workflow-engine/internal/domain"
)

type requestMetadataKey struct{}

// RequestMetadata 只携带经过格式处理的追踪字段，不表示身份、租户或授权上下文。
type RequestMetadata struct {
	RequestID   string
	TraceParent string
	TraceState  string
}

// MetadataFromContext 供下游关联请求；后台调度可以没有入站追踪。
func MetadataFromContext(ctx context.Context) (RequestMetadata, bool) {
	m, ok := ctx.Value(requestMetadataKey{}).(RequestMetadata)
	return m, ok
}

// WithRequestMetadata 只在 PrepareHeaders 成功后调用，捕获规范化字段而非原始头。
func WithRequestMetadata(r *http.Request) context.Context {
	m := RequestMetadata{RequestID: r.Header.Get("X-Request-ID"), TraceParent: r.Header.Get("traceparent"),
		TraceState: r.Header.Get("tracestate")}
	return context.WithValue(r.Context(), requestMetadataKey{}, m)
}

// PrepareHeaders 生成追踪所需的响应头，同时更新请求头供下游传播。
// 生成请求编号的策略由宿主注入，协议层不依赖运行用例或数据库。
func PrepareHeaders(w http.ResponseWriter, r *http.Request, newID func() (string, error)) bool {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	id := r.Header.Get("X-Request-ID")
	if !domain.IsRef(id) {
		var err error
		id, err = newID()
		if err != nil {
			return false
		}
	}
	w.Header().Set("X-Request-ID", id)
	r.Header.Set("X-Request-ID", id)
	return assignTrace(w, r)
}

// assignTrace 只接收合法的 W3C v00，生成子跨度；无效或多值父头不传播原追踪状态。
func assignTrace(w http.ResponseWriter, r *http.Request) bool {
	original := r.Header.Get("traceparent")
	var entropy [24]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return false
	}
	trace, flags := hex.EncodeToString(entropy[:16]), "00"
	x := strings.Split(original, "-")
	if len(r.Header.Values("traceparent")) == 1 && len(x) == 4 && x[0] == "00" &&
		validTraceHex(x[1], 32, true) && validTraceHex(x[2], 16, true) && validTraceHex(x[3], 2, false) {
		trace, flags = x[1], x[3]
		state := strings.Join(r.Header.Values("tracestate"), ",")
		if validTraceState(state) {
			r.Header.Set("tracestate", state)
		} else {
			r.Header.Del("tracestate")
		}
	} else {
		r.Header.Del("tracestate")
	}
	parent := "00-" + trace + "-" + hex.EncodeToString(entropy[16:]) + "-" + flags
	r.Header.Set("traceparent", parent)
	w.Header().Set("traceparent", parent)
	return true
}

// 标识符必须为定宽小写十六进制；trace ID 与 span ID 另外拒绝全零值。
func validTraceHex(s string, n int, nonzero bool) bool {
	if len(s) != n || (nonzero && strings.Trim(s, "0") == "") || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// 支持简单供应商键和包含租户标签的供应商键。前后空白在解析每个成员时去掉。
var traceStateKey = regexp.MustCompile(`^([a-z][a-z0-9_*/-]{0,255}|` +
	`[a-z0-9][a-z0-9_*/-]{0,240}@[a-z][a-z0-9_*/-]{0,13})$`)

// 任一成员有歧义时丢弃整个状态，不尝试修补重复键或保留部分列表。
func validTraceState(state string) bool {
	if state == "" || len(state) > 512 {
		return false
	}
	seen := map[string]bool{}
	for _, raw := range strings.Split(state, ",") {
		entry := strings.Trim(raw, " \t")
		key, value, ok := strings.Cut(entry, "=")
		if !ok || !traceStateKey.MatchString(key) || seen[key] || len(seen) >= 32 ||
			len(value) == 0 || len(value) > 256 {
			return false
		}
		for _, c := range value {
			if c < 0x20 || c > 0x7e || c == '=' || c == ',' {
				return false
			}
		}
		seen[key] = true
	}
	return true
}
