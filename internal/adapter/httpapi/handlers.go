// Package httpapi 的 handlers.go 把九项正式契约映射到应用用例。
package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/adapter/httpwire"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/application"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 命令键公共头与业务截止等常量，避免在函数内出现裸字面量。
const (
	headerIdempotencyKey = "Idempotency-Key"
	headerLocation       = "Location"
	operationsPath       = "/internal/v1/workflow-run-operations/"
	defaultSchemaVersion = "workflow-dsl-v1"
)

// StartRequest 是 startWorkflowRun 的强校验请求体。
type StartRequest struct {
	TaskID           string `json:"task_id"`
	AttemptID        string `json:"attempt_id"`
	WorkflowID       string `json:"workflow_id"`
	VersionID        string `json:"version_id"`
	DefinitionDigest string `json:"definition_digest"`
	ManifestDigest   string `json:"manifest_digest"`
	InputSnapshotRef string `json:"input_snapshot_ref"`
	DeadlineAt       string `json:"deadline_at"`
	Purpose          string `json:"purpose"`
	DispatchGrantRef string `json:"dispatch_grant_ref"`
	BudgetRef        string `json:"budget_ref"`
}

// CommandRequest 是取消与恢复的公共请求体。
type CommandRequest struct {
	RunID       string `json:"run_id"`
	Reason      string `json:"reason"`
	DecisionRef string `json:"decision_ref"`
	Epoch       string `json:"execution_epoch"`
}

// ProofRequest 是节点证明查验请求体，工具调用必填 tool_ref。
type ProofRequest struct {
	Phase              string `json:"phase"`
	NodeExecutionID    string `json:"node_execution_id"`
	InvocationID       string `json:"invocation_id"`
	ResourceVersionRef string `json:"resource_version_ref"`
	Action             string `json:"action"`
	ToolRef            string `json:"tool_ref"`
}

// start 严格解码后受理命令，202 仅表示持久受理。
func (h *Handler) start(w http.ResponseWriter, r *http.Request, ctx httpwire.RequestContext) {
	var body StartRequest
	if err := httpwire.DecodeStrict(r, &body); err != nil || !validStart(body) {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	key := r.Header.Get(headerIdempotencyKey)
	if err := httpwire.ValidateRef(key); err != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	// 作用域取组合根配置与在线身份返回的稳定调用方，不读自报头或可刷新凭据。
	// 绑定事实由应用端口向任务中心在线确认，传输层不得预置绑定标志。
	spec := application.RunSpec{RunID: "run-" + ctx.RequestID, TaskID: body.TaskID,
		AttemptID: body.AttemptID, InputSnapshotRef: body.InputSnapshotRef,
		DispatchGrantRef: body.DispatchGrantRef, DeadlineAt: body.DeadlineAt,
		BudgetRef: body.BudgetRef, IdempotencyKey: key,
		Tenant: h.scope.Tenant, Environment: h.scope.Environment, Caller: ctx.Workload,
		Seal: domain.Seal{WorkflowID: body.WorkflowID, VersionID: body.VersionID,
			Purpose: body.Purpose, DefinitionDigest: body.DefinitionDigest,
			ManifestDigest: body.ManifestDigest, SchemaVersion: defaultSchemaVersion}}
	receipt, err := h.engine.Start(r.Context(), spec)
	if err != nil {
		writeCoded(w, err)
		return
	}
	w.Header().Set(headerLocation, operationsPath+receipt.OperationID)
	httpwire.WriteAccepted(w, receipt)
}

// validStart 校验 UUID、双摘要、UTC 时间、Ref 与用途边界。
func validStart(body StartRequest) bool {
	// workflow_id 与 version_id 按目标评审稿的 uuid 形态严格校验，Ref 字段仍走 Ref 校验。
	if httpwire.ValidateUUID(body.WorkflowID) != nil || httpwire.ValidateUUID(body.VersionID) != nil {
		return false
	}
	if httpwire.ValidateRef(body.TaskID) != nil || httpwire.ValidateRef(body.AttemptID) != nil ||
		httpwire.ValidateRef(body.InputSnapshotRef) != nil ||
		httpwire.ValidateRef(body.DispatchGrantRef) != nil {
		return false
	}
	if httpwire.ValidateDigest(body.DefinitionDigest) != nil ||
		httpwire.ValidateDigest(body.ManifestDigest) != nil ||
		httpwire.ValidateTime(body.DeadlineAt) != nil {
		return false
	}
	return body.Purpose == domain.PurposeDebug || body.Purpose == domain.PurposeRelease
}

// getRun 返回一致性视图，无成果资格时引用为 null。
func (h *Handler) getRun(w http.ResponseWriter, r *http.Request) {
	id, ok := checkedID(w, r.URL.Path)
	if !ok {
		return
	}
	view, err := h.engine.Inspect(id)
	if err != nil {
		writeCoded(w, err)
		return
	}
	httpwire.WriteOK(w, map[string]interface{}{"run_id": view.Run.ID, "state": view.Run.State,
		"execution_epoch": strconv.FormatInt(view.Run.Epoch, 10), "events_cursor": view.EventsCursor,
		"failure_code": nullIfEmpty(view.Run.FailureCode), "result_ref": nullIfEmpty(view.Run.ResultRef)})
}

// listEvents 按排他游标返回升序事件页与始终可用的 resume_cursor。
func (h *Handler) listEvents(w http.ResponseWriter, r *http.Request) {
	limit, err := httpwire.ParseLimit(r.URL.Query().Get("limit"))
	cursor := r.URL.Query().Get("cursor")
	if err != nil || httpwire.ValidateCursor(cursor) != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	id, ok := checkedID(w, r.URL.Path, "events")
	if !ok {
		return
	}
	// 确空页由应用层正常返回，只有越过事件保留边界才判为冲突。
	page, err := h.engine.ReadEvents(id, cursor, limit)
	if err != nil {
		writeCoded(w, err)
		return
	}
	httpwire.WriteOK(w, map[string]interface{}{"events": page.Events,
		"next_cursor": page.NextCursor, "resume_cursor": page.ResumeCursor})
}

// listNodeExecutions 按不可变坐标稳定分页，无节点读权时整条隐藏。
func (h *Handler) listNodeExecutions(w http.ResponseWriter, r *http.Request) {
	limit, err := httpwire.ParseLimit(r.URL.Query().Get("limit"))
	if err != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	id, ok := checkedID(w, r.URL.Path, "node-executions")
	if !ok {
		return
	}
	items, err := h.engine.ListNodeExecutions(id, r.URL.Query().Get("cursor"), limit)
	if err != nil {
		writeCoded(w, err)
		return
	}
	httpwire.WriteOK(w, map[string]interface{}{"node_executions": items})
}

// cancel 受理取消命令，NOOP 回执返回 200。
func (h *Handler) cancel(w http.ResponseWriter, r *http.Request) {
	var body CommandRequest
	if err := httpwire.DecodeStrict(r, &body); err != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	key := r.Header.Get(headerIdempotencyKey)
	if httpwire.ValidateRef(key) != nil || httpwire.ValidateDecimal(body.Epoch) != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	epoch, _ := strconv.ParseInt(body.Epoch, 10, 64)
	id, ok := checkedID(w, r.URL.Path, "cancellations")
	if !ok {
		return
	}
	receipt, err := h.engine.Cancel(r.Context(), id, key, body.Epoch, epoch)
	if err != nil {
		writeCoded(w, err)
		return
	}
	if receipt.NOOP {
		httpwire.WriteOK(w, map[string]interface{}{"result": "NOOP", "run_id": receipt.RunID})
		return
	}
	w.Header().Set(headerLocation, operationsPath+receipt.OperationID)
	httpwire.WriteAccepted(w, receipt)
}

// resume 只受理安全 WAITING，恢复决定一次消费。
func (h *Handler) resume(w http.ResponseWriter, r *http.Request) {
	var body CommandRequest
	if err := httpwire.DecodeStrict(r, &body); err != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	key := r.Header.Get(headerIdempotencyKey)
	if httpwire.ValidateRef(key) != nil || httpwire.ValidateDecimal(body.Epoch) != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	epoch, _ := strconv.ParseInt(body.Epoch, 10, 64)
	id, ok := checkedID(w, r.URL.Path, "resumptions")
	if !ok {
		return
	}
	receipt, err := h.engine.Resume(r.Context(), id, key, body.DecisionRef, epoch)
	if err != nil {
		writeCoded(w, err)
		return
	}
	w.Header().Set(headerLocation, operationsPath+receipt.OperationID)
	httpwire.WriteAccepted(w, receipt)
}

// getOperation 按原键或 Location 查证命令回执。
func (h *Handler) getOperation(w http.ResponseWriter, r *http.Request) {
	id, ok := checkedID(w, r.URL.Path)
	if !ok {
		return
	}
	receipt, err := h.engine.GetOperation(id)
	if err != nil {
		writeCoded(w, err)
		return
	}
	httpwire.WriteOK(w, map[string]interface{}{"operation_id": receipt.OperationID,
		"run_id": receipt.RunID, "status": receipt.Status})
}

// listCapabilities 校验 registry_revision，权威不可用不返回假空目录。
func (h *Handler) listCapabilities(w http.ResponseWriter, r *http.Request) {
	items, err := h.engine.ListCapabilities(r.Context(), r.URL.Query().Get("registry_revision"))
	if err != nil {
		writeCoded(w, err)
		return
	}
	httpwire.WriteOK(w, map[string]interface{}{"capabilities": items,
		"registry_revision": domain.RegistryRevisionV1()})
}

// verifyProof 仅任务中心专用工作负载可读，不回显 execution_subject_ref。
func (h *Handler) verifyProof(w http.ResponseWriter, r *http.Request, ctx httpwire.RequestContext) {
	var body ProofRequest
	if err := httpwire.DecodeStrict(r, &body); err != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return
	}
	// 传输层只传对账坐标；阶段、纪元与权威事实由应用层回读已持久调用意图。
	// 工作负载取在线身份校验结果，不自报、不硬编码任务中心专用身份。
	coordinates := domain.CallIntent{NodeExecutionID: body.NodeExecutionID,
		InvocationID: body.InvocationID, ResourceVersionRef: body.ResourceVersionRef,
		Action: body.Action}
	if err := h.engine.VerifyNodeProof(r.Context(), ctx.Workload, coordinates,
		body.Phase, body.ToolRef); err != nil {
		writeCoded(w, err)
		return
	}
	httpwire.WriteOK(w, map[string]interface{}{"verified": true})
}

// checkedID 取动态路径标识并严格校验 UUID，形态不符时按已登记请求错误拒绝。
func checkedID(w http.ResponseWriter, path string, suffixes ...string) (string, bool) {
	// run_id 与 operation_id 均按 uuid 形态核对，形态不符即按已登记请求错误拒绝。
	id := pathID(path, suffixes...)
	if httpwire.ValidateUUID(id) != nil {
		httpwire.WriteError(w, specconst.CodeBadRequest)
		return "", false
	}
	return id, true
}

// pathID 从动态路径中取稳定标识，去掉已知的静态尾段。
func pathID(path string, suffixes ...string) string {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	for index := len(parts) - 1; index >= 0; index-- {
		for _, suffix := range suffixes {
			if parts[index] == suffix {
				return parts[index-1]
			}
		}
	}
	return parts[len(parts)-1]
}

// nullIfEmpty 保证无查看资格的引用返回 null 而非隐藏整个状态。
func nullIfEmpty(value string) interface{} {
	if value == "" {
		return nil
	}
	return value
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 租约以运行库数据库时间判定，旧实例不得提交推进
// 执行纪元严格递增，迟到提交被围栏拒绝
// 未知回执显式待核对，不换键重发、不自动恢复
// 受理、调度、恢复与跨域等待分别确认读权
// 外部动作只经资源适配器逐次在线验权
// 派发授权只用于首次受理，不兑换网关凭据
// 统一信封三字段齐全，异常必须同时带码与描述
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
// 两库按稳定标识对齐，域外引用由权威接口校验
// 写后确认从主库读取，不从滞后副本领取
// 固定加锁顺序为尝试、决定、运行，不引入分布式提交
// 恢复决定在租户与环境内一次消费，不改写输入版本
// 非可信代码经统一沙箱契约，不退回宿主进程
// 双语言隔离能力同时验收，任一失败即整项失败
// 具名输出逐项校验，缺项不得解锁后继
// 探针与静态预检不作依赖就绪或放行证明
// 默认构建不注入内存夹具或静态开发身份
// 证据按四级标注，静态校验不提级为联签或验收
// 门禁移交不等于解除，更不等于候选启用
// 归档不勾选未测试 Case，不解除待签台账
// 分层保持单向依赖，组内交接走应用端口
// 传输层不直接导入基础设施仓储实现
// 域外权威不可用时按对应依赖错误分级关闭
// 请求标识与禁止缓存头在所有响应中齐备
// 方法不匹配时无正文并回允许方法列表
