package identityhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"time"
	"unicode/utf8"
)

// replyEnvelope 是 Identity 严格三字段信封；Code 指针区分 0 与缺失或 null。
type replyEnvelope struct {
	Code    *int            `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

// readReply 不把 HTTP 200 等同于许可，也不采信代理或非预期状态码返回的错误信封。
// 两个 Identity 路由均明确设定 no-store；缺失或多值表示未通过协议检查。
func readReply(ctx context.Context, res *http.Response) (json.RawMessage, error) {
	media, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	cache := res.Header.Values("Cache-Control")
	if err != nil || media != "application/json" || len(res.Header.Values("Content-Type")) != 1 ||
		len(cache) != 1 || cache[0] != "no-store" || len(res.Header.Values("Content-Encoding")) != 0 {
		return nil, ErrUnavailable
	}
	// 不信任 Content-Length；从流读取上限加一字节防止超长或截断数据通过验证。
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	var reply replyEnvelope
	if err != nil || len(raw) > maxBody || !exactFields(raw, &reply, "code", "message", "data") ||
		reply.Code == nil || reply.Message == "" || ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	if res.StatusCode != http.StatusOK || *reply.Code != 0 || reply.Message != "success" {
		return nil, replyFailure(res.StatusCode, *reply.Code, reply.Data)
	}
	return reply.Data, nil
}

// replyFailure 只映射本接口登记的状态码；不将普通 409 当成可重试或未提交证明。
// Identity 409001 既可能表示尚未绑定，也可能表示原委托已失效，必须由宿主查证。
func replyFailure(status, code int, data json.RawMessage) error {
	if status != code/1000 || string(bytes.TrimSpace(data)) != "null" {
		return ErrUnavailable
	}
	switch code {
	case 400001, 400002, 400003:
		return ErrInput
	case 403001:
		return ErrDenied
	case 409001:
		return ErrNotCurrent
	case 409002:
		return ErrConflict
	default:
		return ErrUnavailable
	}
}

// exactObject 在解码前逐个读取精确字段名，防止 Go 默认大小写宽松匹配及重复键覆盖。
// 只接受完整对象和所有规定字段，禁止未知字段、重复字段、尾随 JSON 或非法 UTF-8。
func exactObject(raw []byte, names ...string) (map[string]json.RawMessage, bool) {
	if !utf8.Valid(raw) {
		return nil, false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if start, err := d.Token(); err != nil || start != json.Delim('{') {
		return nil, false
	}
	allowed := make(map[string]bool, len(names))
	for _, name := range names {
		allowed[name] = true
	}
	out := make(map[string]json.RawMessage, len(names))
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || !allowed[name] || out[name] != nil {
			return nil, false
		}
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return nil, false
		}
		out[name] = value
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') || len(out) != len(names) {
		return nil, false
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, false
	}
	return out, true
}

// exactFields 不向调用方返回解码器的原始错误（其中可能包含回包内容）。
func exactFields(raw []byte, out any, names ...string) bool {
	_, ok := exactObject(raw, names...)
	return ok && json.Unmarshal(raw, out) == nil
}

// decodeReceipt 对两层嵌套坐标再执行同样的精确形状验证，不能只依赖外层字段检查。
func decodeReceipt(raw []byte, out any, names ...string) bool {
	fields, ok := exactObject(raw, names...)
	if !ok {
		return false
	}
	_, validBinding := exactObject(fields["binding"], "task_id", "attempt_id", "run_id", "node_execution_id",
		"execution_epoch", "version_id", "invocation_id")
	_, validTarget := exactObject(fields["target"], "kind", "resource_version_ref", "action", "tool_ref")
	return validBinding && validTarget && json.Unmarshal(raw, out) == nil
}

// exchangeReceipt 是实际回包；不要求不存在的 delegation_ref 或 execution_subject 回显。
// 原委托的引用由调用本身约束，回包的坐标、目标、受众及期限仍必须逐项匹配。
type exchangeReceipt struct {
	ID       string    `json:"credential_id"`
	Token    string    `json:"access_token"`
	Type     string    `json:"token_type"`
	Audience string    `json:"audience"`
	Expires  time.Time `json:"expires_at"`
	Binding  Binding   `json:"binding"`
	Target   Target    `json:"target"`
}

// readCredential 在最后一刻核对当前有效性，异常路径不会交付部分秘密。
func readCredential(ctx context.Context, raw []byte, in ExchangeRequest, audience string) (Credential, error) {
	var out exchangeReceipt
	if !decodeReceipt(raw, &out, "credential_id", "access_token", "token_type", "audience", "expires_at",
		"binding", "target") || !validIDs(out.ID) || len(out.Token) > 512 || !bearer.MatchString(out.Token) ||
		out.Type != "Bearer" || out.Audience != audience ||
		out.Binding != in.Binding || out.Target != in.Target ||
		!validExpiry(out.Expires, in.Delegation.Expires, time.Now()) || ctx.Err() != nil {
		return Credential{}, ErrUnavailable
	}
	return Credential{ID: out.ID, Type: out.Type, Audience: out.Audience, DelegationRef: in.Delegation.Ref,
		Expires: out.Expires, Binding: out.Binding, Target: out.Target, token: out.Token}, nil
}
