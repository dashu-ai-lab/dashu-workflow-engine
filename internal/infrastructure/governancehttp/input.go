package governancehttp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/domain"
)

const debugInputPath = "/internal/v1/workflow-debug-inputs/read"
const debugInputLimit = 1 << 20

// DebugInputClient 每次从治理重新读取锁定输入；不记忆成功响应或用本地空对象代替。
// 令牌供应者必须按调用的租户环境在线取得 INPUT_READ 专用短期凭据。
type DebugInputClient struct {
	endpoint string
	client   *http.Client
	token    func(context.Context, application.Dispatch) (string, error)
}

// NewDebugInput 将请求限定在显式装配的固定 HTTPS 源；传输须由可信宿主供应。
// 不跟随重定向，避免将凭据转发到其他监听器或服务。
func NewDebugInput(origin string, transport http.RoundTripper,
	token func(context.Context, application.Dispatch) (string, error)) (*DebugInputClient, error) {
	u, err := url.Parse(origin)
	if err != nil || transport == nil || token == nil || u.Scheme != "https" || u.Hostname() == "" ||
		u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery ||
		strings.ContainsAny(origin, "%#") {
		return nil, application.ErrInput
	}
	u.Path = debugInputPath
	return &DebugInputClient{endpoint: u.String(), token: token, client: &http.Client{
		Transport: transport, Timeout: 6 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// debugInputWire 刻意不含 GrantRef。运行库不会保留启动授权，治理通过坐标查找原派发。
type debugInputWire struct {
	Phase    string `json:"phase"`
	Task     string `json:"task_id"`
	Attempt  string `json:"attempt_id"`
	Input    string `json:"input_snapshot_ref"`
	Workflow string `json:"workflow_id"`
	Version  string `json:"version_id"`
}

// LoadBoundInput 只读取纯值 DEBUG 快照。正式输入和材料不能降级为调试请求。
// 凭据获取与 HTTP 使用同一超时，失败不重试。请求是只读，不发送命令幂等键。
func (c *DebugInputClient) LoadBoundInput(ctx context.Context, d application.Dispatch) (json.RawMessage, error) {
	if d.Purpose != "DEBUG" {
		return nil, application.ErrPermission
	}
	in := debugInputWire{Phase: "INPUT_READ", Task: d.TaskID, Attempt: d.AttemptID,
		Input: d.InputRef, Workflow: d.Binding.WorkflowID, Version: d.Binding.VersionID}
	for _, ref := range []string{in.Task, in.Attempt, in.Input, in.Workflow, in.Version,
		d.TenantID, d.EnvironmentRef} {
		if !domain.IsRef(ref) {
			return nil, application.ErrInput
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	// 供应者也不应意外把启动授权用作输入令牌。
	d.GrantRef = ""
	token, err := c.token(ctx, d)
	if err != nil || !validBearer(token) {
		return nil, application.CommandAuthorizationError(err)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return nil, application.ErrInput
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, application.ErrAuthorityUnavailable
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.Do(req)
	if err != nil {
		return nil, application.ErrAuthorityUnavailable
	}
	defer res.Body.Close()
	return decodeDebugInput(ctx, res, in)
}

// decodeDebugInput 校验信封和原坐标，限制响应大小、嵌套和重复字段。
// 原始输入作为 JSON 返回，避免把整数转换成浮点数或解析错误正文。
func decodeDebugInput(ctx context.Context, res *http.Response, in debugInputWire) (json.RawMessage, error) {
	if res.StatusCode == http.StatusForbidden || res.StatusCode == http.StatusUnauthorized {
		return nil, application.ErrPermission
	}
	kind, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode != http.StatusOK || err != nil || kind != "application/json" {
		return nil, application.ErrAuthorityUnavailable
	}
	// 信封仅附加固定字段与最多五个受限长度的坐标，不挤占输入自身的预算。
	const limit = debugInputLimit + 4<<10
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(raw) > limit || ctx.Err() != nil {
		return nil, application.ErrAuthorityUnavailable
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if domain.ScanJSON(d) != nil {
		return nil, application.ErrAuthorityUnavailable
	}
	var reply struct {
		Code    *int   `json:"code"`
		Message string `json:"message"`
		Data    struct {
			debugInputWire
			Values json.RawMessage `json:"input_values"`
		} `json:"data"`
	}
	if domain.DecodeJSON(raw, &reply) != nil || reply.Code == nil || *reply.Code != 0 ||
		reply.Data.debugInputWire != in || len(reply.Data.Values) > debugInputLimit ||
		!bytes.HasPrefix(bytes.TrimSpace(reply.Data.Values), []byte("{")) || ctx.Err() != nil {
		return nil, application.ErrAuthorityUnavailable
	}
	return reply.Data.Values, nil
}
