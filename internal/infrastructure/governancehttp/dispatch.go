// Package governancehttp 负责向治理权威查询工作流启动许可，不承担节点委托签发。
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

const dispatchPath = "/internal/v1/workflow-runtime-authorizations"

// DispatchClient 每次启动或重放都在线查询；不缓存许可，不将启动授权兑换为节点凭据。
// token 必须取得绑定本次派发租户环境的 Engine 专用短期身份。
type DispatchClient struct {
	endpoint string
	client   *http.Client
	token    func(context.Context, application.Dispatch) (string, error)
	now      func() time.Time
}

// NewDispatch 要求固定 HTTPS 源站以及可信的 mTLS 出站传输。
// 不接受动态目标与重定向，不自动寻找环境代理或使用任意证书。
func NewDispatch(origin string, transport http.RoundTripper,
	token func(context.Context, application.Dispatch) (string, error),
) (*DispatchClient, error) {
	u, err := url.Parse(origin)
	if err != nil || transport == nil || token == nil || u.Scheme != "https" || u.Hostname() == "" ||
		u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery ||
		strings.ContainsAny(origin, "%#") {
		return nil, application.ErrInput
	}
	u.Path = dispatchPath
	return &DispatchClient{endpoint: u.String(), token: token, now: time.Now, client: &http.Client{
		Transport: transport, Timeout: 6 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// dispatchWire 显式投影阶段允许的字段；不发送租户、环境、执行主体或尚未分配的运行 ID。
type dispatchWire struct {
	Phase      string    `json:"phase"`
	Grant      string    `json:"dispatch_grant_ref"`
	Task       string    `json:"task_id"`
	Attempt    string    `json:"attempt_id"`
	Workflow   string    `json:"workflow_id"`
	Version    string    `json:"version_id"`
	Definition string    `json:"definition_digest"`
	Manifest   string    `json:"manifest_digest"`
	Input      string    `json:"input_snapshot_ref"`
	Purpose    string    `json:"purpose"`
	Deadline   time.Time `json:"deadline_at"`
	Release    string    `json:"release_ref,omitempty"`
	Budget     string    `json:"budget_ref,omitempty"`
}

// AuthorizeDispatch 先取得当前凭据，再校验治理返回的回显和时效；HTTP 成功本身不是许可。
func (c *DispatchClient) AuthorizeDispatch(ctx context.Context, d application.Dispatch) error {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	d.Deadline = d.Deadline.UTC().Truncate(time.Microsecond)
	token, err := c.token(ctx, d)
	if err != nil || !validBearer(token) {
		return application.ErrAuthorityUnavailable
	}
	b := d.Binding
	body, err := json.Marshal(dispatchWire{Phase: "DISPATCH", Grant: d.GrantRef, Task: d.TaskID,
		Attempt: d.AttemptID, Workflow: b.WorkflowID, Version: b.VersionID, Definition: b.DefinitionDigest,
		Manifest: b.ManifestDigest, Input: d.InputRef, Purpose: d.Purpose, Deadline: d.Deadline,
		Release: d.ReleaseRef, Budget: d.BudgetRef})
	if err != nil {
		return application.ErrInput
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return application.ErrAuthorityUnavailable
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	started := c.now()
	res, err := c.client.Do(req)
	if err != nil {
		return application.ErrAuthorityUnavailable
	}
	defer res.Body.Close()
	return c.checkReply(ctx, res, d, started)
}

// validBearer 拒绝可造成多值或头部注入的令牌，远端诊断不包含该值。
func validBearer(value string) bool {
	if value == "" || len(value) > 8192 {
		return false
	}
	for _, r := range value {
		if r <= 32 || r >= 127 || r == ',' {
			return false
		}
	}
	return true
}

// dispatchEvidence 刻意不携带节点、网关或 Identity 委托材料。
type dispatchEvidence struct {
	Grant     string    `json:"dispatch_grant_ref"`
	Task      string    `json:"task_id"`
	Attempt   string    `json:"attempt_id"`
	Policy    string    `json:"policy_revision"`
	CheckedAt time.Time `json:"checked_at"`
	ExpiresAt time.Time `json:"expires_at"`
	Deadline  time.Time `json:"deadline_at"`
}

// checkReply 区分撤权与依赖故障；异常格式、超长或错绑的证据一律失败关闭。
func (c *DispatchClient) checkReply(ctx context.Context, res *http.Response, d application.Dispatch,
	started time.Time) error {
	if res.StatusCode == http.StatusForbidden || res.StatusCode == http.StatusUnauthorized {
		return application.ErrPermission
	}
	if res.StatusCode == http.StatusNotFound {
		return application.ErrNotFound
	}
	kind, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode != http.StatusOK || err != nil || kind != "application/json" {
		return application.ErrAuthorityUnavailable
	}
	const limit = 16 << 10
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	var reply struct {
		Code    *int             `json:"code"`
		Message string           `json:"message"`
		Data    dispatchEvidence `json:"data"`
	}
	if err != nil || len(raw) > limit || domain.DecodeJSON(raw, &reply) != nil || reply.Code == nil ||
		*reply.Code != 0 || ctx.Err() != nil {
		return application.ErrAuthorityUnavailable
	}
	e, now := reply.Data, c.now()
	if e.Grant != d.GrantRef || e.Task != d.TaskID || e.Attempt != d.AttemptID || !e.Deadline.Equal(d.Deadline) ||
		!domain.IsRef(e.Policy) || e.CheckedAt.Before(started.Add(-5*time.Second)) ||
		e.CheckedAt.After(now.Add(5*time.Second)) || !e.CheckedAt.Before(e.ExpiresAt) {
		return application.ErrAuthorityUnavailable
	}
	if !now.Before(e.ExpiresAt) || !now.Before(e.Deadline) {
		return application.ErrPermission
	}
	return nil
}

var _ application.DispatchAuthority = (*DispatchClient)(nil)
