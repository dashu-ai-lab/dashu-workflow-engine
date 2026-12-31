// Package httpapi 的 router.go 只注册九项正式路由并提供统一公共线规。
package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/adapter/httpwire"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/application"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

const audience = "workflow-engine"

// API 是由传输层（调用方）定义的应用端口，构造注入且不反向依赖传输层。
type API interface {
	VerifyIdentity(ctx context.Context, bearer, audience, action string) (string, error)
	Start(ctx context.Context, spec application.RunSpec) (application.CommandReceipt, error)
	Inspect(runID string) (application.RunView, error)
	GetOperation(operationID string) (application.CommandReceipt, error)
	ReadEvents(runID, cursor string, limit int) (application.EventPage, error)
	ListNodeExecutions(runID, cursor string, limit int) ([]domain.NodeResult, error)
	Cancel(ctx context.Context, runID, key, epochText string, epoch int64) (application.CommandReceipt, error)
	Resume(ctx context.Context, runID, key, decisionRef string, epoch int64) (application.CommandReceipt, error)
	ListCapabilities(ctx context.Context, revision string) ([]application.NodeCapability, error)
	VerifyNodeProof(ctx context.Context, workload string, intent domain.CallIntent,
		phase, toolRef string) error
}

// Scope 是组合根注入的部署作用域；稳定服务调用方由在线身份校验给出，不从请求头自报。
type Scope struct {
	Tenant      string
	Environment string
}

// Handler 是唯一 HTTP 入口，候选操作不进入路由表。
type Handler struct {
	engine API
	scope  Scope
	routes map[string]Route
	paths  map[string][]string
}

// NewHandler 由组合根注入应用端口与部署作用域，目录恰好九项。
func NewHandler(engine API, scope Scope) *Handler {
	handler := &Handler{engine: engine, scope: scope,
		routes: map[string]Route{}, paths: map[string][]string{}}
	for _, route := range Catalog() {
		handler.routes[route.Method+" "+route.Path] = route
		handler.paths[route.Path] = append(handler.paths[route.Path], route.Method)
	}
	return handler
}

// ServeHTTP 依次处理公共头、目录、405、在线身份与业务用例。
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := httpwire.Prepare(w, r)
	path := normalizePath(r.URL.Path)
	methods, known := h.paths[path]
	if !known {
		httpwire.WriteError(w, specconst.CodeNotFound)
		return
	}
	route, ok := h.routes[r.Method+" "+path]
	if !ok {
		httpwire.WriteMethodNotAllowed(w, strings.Join(methods, ", "))
		return
	}
	workload, err := h.engine.VerifyIdentity(r.Context(), ctx.Bearer, audience, route.Action)
	if err != nil {
		writeCoded(w, err)
		return
	}
	ctx.Workload = workload
	h.dispatch(w, r, route, ctx)
}

// dispatch 按 operationId 分派，不虚构服务内动作的 HTTP 入口。
func (h *Handler) dispatch(w http.ResponseWriter, r *http.Request, route Route,
	ctx httpwire.RequestContext) {
	switch route.OperationID {
	case "startWorkflowRun":
		h.start(w, r, ctx)
	case "getWorkflowRun":
		h.getRun(w, r)
	case "listWorkflowRunEvents":
		h.listEvents(w, r)
	case "listWorkflowNodeExecutions":
		h.listNodeExecutions(w, r)
	case "cancelWorkflowRun":
		h.cancel(w, r)
	case "resumeWorkflowRun":
		h.resume(w, r)
	case "getWorkflowRunOperation":
		h.getOperation(w, r)
	case "listWorkflowNodeCapabilities":
		h.listCapabilities(w, r)
	case "verifyWorkflowNodeProof":
		h.verifyProof(w, r, ctx)
	default:
		httpwire.WriteError(w, specconst.CodeNotFound)
	}
}

// writeCoded 把带码错误写成三字段信封，未分类错误按依赖未确认失败关闭。
func writeCoded(w http.ResponseWriter, err error) {
	var coded specconst.CodedError
	if errors.As(err, &coded) {
		httpwire.WriteError(w, coded.Code)
		return
	}
	httpwire.WriteError(w, specconst.CodeDependencyUnknown)
}

// normalizePath 把动态段归一到目录形态，避免以任意路径绕过目录核对。
func normalizePath(raw string) string {
	parts := strings.Split(strings.Trim(raw, "/"), "/")
	for index, part := range parts {
		if index > 0 && part != "" {
			if parts[index-1] == "workflow-runs" && isDynamicRunSegment(part) {
				parts[index] = "{run_id}"
			}
			if parts[index-1] == "workflow-run-operations" {
				parts[index] = "{operation_id}"
			}
		}
	}
	return "/" + strings.Join(parts, "/")
}

// isDynamicRunSegment 排除已知静态子路径，其余视为 run_id 占位。
func isDynamicRunSegment(part string) bool {
	switch part {
	case "events", "node-executions", "cancellations", "resumptions":
		return false
	default:
		return true
	}
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 六位错误码前三位与 HTTP 状态一致
// 严格解码拒绝未知字段、宽松类型与超长正文
// 分页上限不回落默认值，占位符不作可用游标
// 事件序号按运行单调递增并与关键状态同事务提交
// 成果事件需成果引用与当前授权俱备，否则整条隐藏
// 编译计划是可重建的内部派生物，不对外发布
// 确切封存版本与双摘要不符时拒绝正式调度
// 处理器按三元组精确绑定并自行声明支持摘要
// 变量池区分缺失、空值与空数组，不做隐式转换
// 兄弟分支越界读取被拒，不越过控制依赖取值
// 大文本与敏感正文以受保护引用承载，不进事件日志
// 就绪集合由已提交节点结果推导，不另建队列权威
// 汇合节点只入队一次，等待全部有效前驱
// 并行迭代与人工介入属 W3 目标，须独立联签
// 串行只是并发上限为一的依赖图，不另造执行服务
// 四步推进依次为受理编译、调度、执行与提交恢复
// 一次事务写节点结果、推进依据与相应事件
// 提交时锁后复核租约所有者、纪元与取消条件
// 事务外运行节点与续租，不持行锁等待外部应答
// 交接按已提交、证实未发送、可信回执与未知分类
// 取消、撤权、接管与发送资格授予串行裁决
// 引擎终态不等于根任务终态，回传按原关联重送
// 运行库与对象仓独立账号、独立连接与本地事务
// 跨库外键、跨库连接查询与共享写角色一律拒绝
// 唯一 SQL 入口仅只读对齐，不参与通配执行
// 运行身份不执行建表或历史编号迁移脚本
