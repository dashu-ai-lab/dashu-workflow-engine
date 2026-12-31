// Package httpapi 将工作流引擎用例映射为内部 HTTP 端点，不装配数据库或权威实现。
package httpapi

import (
	"context"
	"errors"
	"net/http"
	"path"
	"strconv"
	"time"

	"dashu-ai/workflow-engine/internal/adapter/httpwire"
	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/domain"
)

const engineAudience = "workflow-engine"

var (
	ErrAuthentication = errors.New("服务身份无效")
	// 只有身份权威确认到期才能使用该分类，不通过本地推断或上游文案判定。
	ErrAuthenticationExpired = errors.New("服务凭据已过期")

	// 复用应用错误哨兵，保持跨边界的 errors.Is 语义；对外编码在 transport.go。
	ErrStoreUnavailable     = application.ErrStoreUnavailable
	ErrAuthorityUnavailable = application.ErrAuthorityUnavailable
	ErrPermission           = application.ErrPermission
	ErrNotFound             = application.ErrNotFound
	ErrInput                = application.ErrInput
	ErrDefinition           = application.ErrDefinition
	ErrIdempotency          = application.ErrIdempotency
	ErrConflict             = application.ErrConflict
	ErrSnapshot             = application.ErrSnapshot
	ErrUnknown              = application.ErrUnknown
	ErrCapacity             = application.ErrCapacity
)

// WorkloadPrincipal 只能来自受信鉴权端口；请求头不允许覆盖租户、环境或调用主体。
type WorkloadPrincipal struct {
	CallerRef      string
	TenantID       string
	EnvironmentRef string
}

// HTTPAccess 将敏感动作绑定到主库解析出的任务尝试及目标，而不是相信调用方自报对象归属。
type HTTPAccess struct {
	Action          string
	RunID           string
	TaskID          string
	AttemptID       string
	OperationID     string
	NodeExecutionID string
}

// HTTPVisibility 由权限权威返回。ViewRef 表示可见范围的稳定修订，用于隔离同一主体的不同游标。
// 未授权的结果和检查点返回空引用；其他已授权的运行元数据仍可读。
type HTTPVisibility struct {
	ViewRef      string
	Result       bool
	Checkpoint   bool
	NodeResults  bool
	Capabilities []string
}

// HTTPAuthority 每次核验受众、工作负载、动作及实时对象权限，不缓存正向许可。
// 只有 Governance 的相应身份可写入或读运行；查询能力可授权给 Definition 与控制面。
// 认证无效返回 ErrAuthentication，权限不够返回 ErrPermission，不可见返回 ErrNotFound。
type HTTPAuthority interface {
	Authenticate(ctx context.Context, bearer, audience, action string) (WorkloadPrincipal, error)
	Authorize(ctx context.Context, principal WorkloadPrincipal, object HTTPAccess) (HTTPVisibility, error)
}

// Ports 是入站端点的最小用例与探针接线。命令端口仍负责各自的在线权威检查。
// 预校验必须在对象鉴权前执行，避免无效请求改变错误类别或触发外部查询。
type Ports struct {
	Reader application.RunQueryStore
	Auth   HTTPAuthority
	Start  func(context.Context, string, string, application.Dispatch) (application.StartReceipt, error)
	Cancel func(
		context.Context, string, string, application.CancelRequest,
	) (application.CommandReceipt, error)
	Resume func(
		context.Context, string, string, application.ResumeRequest,
	) (application.CommandReceipt, error)
	Verify          func(context.Context, application.NodeProofRequest) (application.NodeProof, error)
	ValidStart      func(string, string, application.Dispatch) bool
	NormalizeResume func(*application.ResumeRequest) bool
	ValidProof      func(application.NodeProofRequest) bool
	NormalizeUUID   func(string) string
	StorageReady    func(context.Context) error
	AuthorityReady  func(context.Context) error
}

// Handler 封装入站协议及查询投影，不接受 SQL、连接或事务参数。
type Handler struct {
	ports     Ports
	queries   *application.RunQueries
	cursorKey []byte
}

// New 拒绝缺失的强制端口；仅就绪权威探针可以省略。复制游标密钥以隔离调用方的后续修改。
func New(p Ports, key []byte) (*Handler, error) {
	if p.Reader == nil || p.Auth == nil || p.Start == nil || p.Cancel == nil || p.Resume == nil ||
		p.Verify == nil || p.ValidStart == nil || p.NormalizeResume == nil || p.ValidProof == nil ||
		p.NormalizeUUID == nil || p.StorageReady == nil || len(key) < 32 {
		return nil, ErrInput
	}
	a := &Handler{ports: p, cursorKey: append([]byte(nil), key...)}
	a.queries = application.NewRunQueries(p.Reader, a.authorizeQuery)
	return a, nil
}

const (
	runPath       = "/internal/v1/workflow-runs"
	operationPath = "/internal/v1/workflow-run-operations/"
)

type engineHandler func(http.ResponseWriter, *http.Request, WorkloadPrincipal) error

// Routes 注册内部端点和探针；不把未匹配路径交给默认响应或重定向。
func (a *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+runPath, a.protect("startWorkflowRun", a.startRun))
	mux.HandleFunc("GET "+runPath+"/{run_id}", a.protect("getWorkflowRun", a.getRun))
	mux.HandleFunc("GET "+runPath+"/{run_id}/events", a.protect("listWorkflowRunEvents", a.listEvents))
	mux.HandleFunc("GET "+runPath+"/{run_id}/node-executions", a.protect("listWorkflowNodeExecutions", a.listNodes))
	mux.HandleFunc("POST "+runPath+"/{run_id}/cancellations", a.protect("cancelWorkflowRun", a.cancelRun))
	mux.HandleFunc("POST "+runPath+"/{run_id}/resumptions", a.protect("resumeWorkflowRun", a.resumeRun))
	mux.HandleFunc("GET "+operationPath+"{operation_id}", a.protect("getWorkflowRunOperation", a.getOperation))
	mux.HandleFunc("GET /internal/v1/workflow-node-capabilities",
		a.protect("listWorkflowNodeCapabilities", a.listCapabilities))
	mux.HandleFunc("POST /internal/v1/workflow-node-proof-verifications",
		a.protect("verifyWorkflowNodeProof", a.verifyProof))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeSuccess(w, 200, struct{}{})
	})
	mux.HandleFunc("GET /readyz", a.ready)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !httpwire.PrepareHeaders(w, r, application.NewID) {
			writeProblem(w, ErrStoreUnavailable)
			return
		}
		// 不启用 ServeMux 对非规范路径的自动重定向，避免把内部认证请求移到不同路由。
		_, pattern := mux.Handler(r)
		if pattern == "" || r.URL.Path != path.Clean(r.URL.Path) {
			writeProblem(w, ErrNotFound)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// protect 在读取正文前验证身份；把认证、业务不可见和依赖故障区分开，不记录原请求。
func (a *Handler) protect(action string, h engineHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead {
			writeProblem(w, ErrNotFound)
			return
		}
		bearer, ok := httpwire.Bearer(req)
		if !ok {
			writeProblem(w, ErrAuthentication)
			return
		}
		if req.Method == http.MethodGet && (req.ContentLength > 0 || len(req.TransferEncoding) != 0) {
			writeProblem(w, httpwire.ErrContent)
			return
		}
		ctx, stop := context.WithTimeout(httpwire.WithRequestMetadata(req), 6*time.Second)
		defer stop()
		p, err := a.ports.Auth.Authenticate(ctx, bearer, engineAudience, action)
		if err == nil && (!isRef(p.CallerRef) || !isRef(p.TenantID) || !isRef(p.EnvironmentRef)) {
			err = ErrAuthorityUnavailable
		}
		if err != nil {
			writeProblem(w, authError(err))
			return
		}
		if err := h(w, req.WithContext(ctx), p); err != nil {
			writeProblem(w, err)
		}
	}
}

func authError(err error) error {
	switch {
	case errors.Is(err, ErrAuthenticationExpired):
		return ErrAuthenticationExpired
	case errors.Is(err, ErrAuthentication):
		return ErrAuthentication
	case errors.Is(err, ErrPermission):
		return ErrPermission
	case errors.Is(err, ErrNotFound):
		return ErrNotFound
	default:
		return ErrAuthorityUnavailable
	}
}

func (a *Handler) authorize(ctx context.Context, p WorkloadPrincipal, x HTTPAccess) (HTTPVisibility, error) {
	v, err := a.ports.Auth.Authorize(ctx, p, x)
	if err != nil {
		return HTTPVisibility{}, authError(err)
	}
	return v, nil
}

// 沿用宿主提供的 UUID 规范化规则，不引入数据库驱动依赖。
func (a *Handler) uuidString(s string) string { return a.ports.NormalizeUUID(s) }

// 引用语法与领域一致，不能代替权威校验。
func isRef(s string) bool { return domain.IsRef(s) }

func parseEpoch(text string) int64 {
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != text {
		return 0
	}
	return n
}

func writeSuccess(w http.ResponseWriter, status int, data any) {
	httpwire.WriteEnvelope(w, status, 0, "success", data)
}
