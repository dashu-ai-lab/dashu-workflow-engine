// Package definitionhttp 通过 Definition 的专用授权入口读取已封存快照。
package definitionhttp

import (
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/domain"
)

const (
	versionBase = "/internal/v1/workflow-definitions/"
	// 定义与依赖清单各自有独立体积限制，此处另留空间给协议元数据。
	maxReply = 3 << 20
)

var workflowUUID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// Client 在线取得工作负载身份和版本读取授权；不从运行库读回启动凭据。
type Client struct {
	origin *url.URL
	http   *http.Client
	access func(context.Context, application.Dispatch) (token, grant string, err error)
}

// New 只读取配置中固定的 HTTPS 源站。自定义传输由可信装配层提供，用于私有 CA 或双向 TLS。
func New(origin string, transport http.RoundTripper,
	access func(context.Context, application.Dispatch) (token, grant string, err error),
) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || access == nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawPath != "" || u.ForceQuery || u.RawQuery != "" ||
		strings.ContainsAny(origin, "#%") {
		return nil, application.ErrInput
	}
	if transport == nil {
		// 不从代理环境变量推断受管域的出站路由。
		transport = &http.Transport{TLSHandshakeTimeout: 5 * time.Second, IdleConnTimeout: 30 * time.Second}
	}
	return &Client{origin: u, access: access, http: &http.Client{
		Transport: transport, Timeout: 6 * time.Second,
		// 不得把派发授权交给跳转目的地，即使它仍在同一个域名下。
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// LoadVersion 只按固定工作流和版本取数，不读列表、不回退到草稿或最新版本。
func (c *Client) LoadVersion(ctx context.Context, d application.Dispatch) (application.Version, error) {
	b := d.Binding
	if !workflowUUID.MatchString(b.WorkflowID) || !workflowUUID.MatchString(b.VersionID) ||
		!domain.IsDigest(b.DefinitionDigest) || !domain.IsDigest(b.ManifestDigest) ||
		(d.Purpose != "DEBUG" && d.Purpose != "RELEASE") {
		return application.Version{}, application.ErrInput
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	// 已领取派发不保留启动授权；必须用任务、尝试及版本向当前权威取得读取授权。
	token, grant, err := c.access(ctx, d)
	if err != nil || !headerValue(token, 8192) || !headerValue(grant, 1024) {
		return application.Version{}, unavailable(ctx)
	}
	endpoint := *c.origin
	endpoint.Path = versionBase + b.WorkflowID + "/versions/" + b.VersionID
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return application.Version{}, application.ErrInput
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Workflow-Dispatch-Grant", grant)
	req.Header.Set("Accept", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return application.Version{}, unavailable(ctx)
	}
	defer res.Body.Close()
	// 显式拒绝与不披露版本不混用；后者不推断确切版本是否存在。
	if res.StatusCode == http.StatusForbidden {
		return application.Version{}, application.ErrPermission
	}
	if res.StatusCode == http.StatusNotFound {
		return application.Version{}, application.ErrSnapshot
	}
	kind, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode != http.StatusOK || err != nil || kind != "application/json" {
		return application.Version{}, application.ErrAuthorityUnavailable
	}
	return readVersion(ctx, res.Body, d)
}

// 远端诊断和请求凭据不进入领域错误；取消由调用方单独处理。
func unavailable(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return application.ErrAuthorityUnavailable
}

// 受信引用也须检查传输语法，避免空白、分隔符或控制字符干扰请求头解析。
func headerValue(value string, limit int) bool {
	if value == "" || len(value) > limit {
		return false
	}
	for _, r := range value {
		if r <= 32 || r >= 127 || r == ',' {
			return false
		}
	}
	return true
}

// versionReply 只投影执行所需的字段。扩展元数据不能覆盖派发坐标或参与编译。
type versionReply struct {
	Workflow       string          `json:"workflow_id"`
	Version        string          `json:"version_id"`
	Purpose        string          `json:"purpose"`
	Digest         string          `json:"definition_digest"`
	ManifestDigest string          `json:"manifest_digest"`
	DSL            json.RawMessage `json:"dsl"`
	Manifest       json.RawMessage `json:"dependency_manifest"`
	Compatibility  struct {
		Schema string `json:"dsl_schema_version"`
		Major  string `json:"engine_contract_major"`
	} `json:"engine_compatibility"`
}

// readVersion 分别对照派发、响应元数据、实际快照。任何一处漂移都不能执行。
func readVersion(ctx context.Context, body io.Reader, d application.Dispatch) (application.Version, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxReply+1))
	if err != nil {
		return application.Version{}, unavailable(ctx)
	}
	var reply struct {
		Code *int         `json:"code"`
		Data versionReply `json:"data"`
	}
	if len(raw) > maxReply || json.Unmarshal(raw, &reply) != nil || reply.Code == nil || *reply.Code != 0 {
		return application.Version{}, application.ErrAuthorityUnavailable
	}
	v, b := reply.Data, d.Binding
	wantPurpose := "DEBUG"
	if d.Purpose == "RELEASE" {
		wantPurpose = "RELEASE_CANDIDATE"
	}
	if v.Workflow != b.WorkflowID || v.Version != b.VersionID || v.Purpose != wantPurpose ||
		v.Digest != b.DefinitionDigest || v.ManifestDigest != b.ManifestDigest ||
		v.Compatibility.Major != "1" || v.Compatibility.Schema != "1.0" {
		return application.Version{}, application.ErrSnapshot
	}
	dsl, err := domain.CanonicalDigest(v.DSL)
	manifest, manifestErr := domain.CanonicalDigest(v.Manifest)
	if err != nil || manifestErr != nil || dsl != b.DefinitionDigest || manifest != b.ManifestDigest {
		return application.Version{}, application.ErrSnapshot
	}
	return application.Version{WorkflowID: v.Workflow, VersionID: v.Version, Purpose: v.Purpose,
		Definition: v.DSL, Manifest: v.Manifest}, nil
}
