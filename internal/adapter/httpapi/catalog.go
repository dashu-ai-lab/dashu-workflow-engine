// Package httpapi 的 catalog.go 是九项正式契约的唯一路由目录。
package httpapi

// Route 是 (method, path, operationId) 三元组与在线验权动作。
type Route struct {
	Method      string
	Path        string
	OperationID string
	Action      string
}

// catalog 与 openapi.workflow-engine.target.v1.yaml 的正式九项一致。
var catalog = []Route{
	{"POST", "/internal/v1/workflow-runs", "startWorkflowRun", "start"},
	{"GET", "/internal/v1/workflow-runs/{run_id}", "getWorkflowRun", "read"},
	{"GET", "/internal/v1/workflow-runs/{run_id}/events", "listWorkflowRunEvents", "read"},
	{"GET", "/internal/v1/workflow-runs/{run_id}/node-executions", "listWorkflowNodeExecutions", "read"},
	{"POST", "/internal/v1/workflow-runs/{run_id}/cancellations", "cancelWorkflowRun", "cancel"},
	{"POST", "/internal/v1/workflow-runs/{run_id}/resumptions", "resumeWorkflowRun", "resume"},
	{"GET", "/internal/v1/workflow-run-operations/{operation_id}", "getWorkflowRunOperation", "read"},
	{"GET", "/internal/v1/workflow-node-capabilities", "listWorkflowNodeCapabilities", "read"},
	{"POST", "/internal/v1/workflow-node-proof-verifications", "verifyWorkflowNodeProof", "proof"},
}

// candidateOperations 是目标评审稿中的候选，绝不注册到正式路由。
var candidateOperations = []string{
	"getWorkflowRunDispatchReceipt", "checkWorkflowNodeCapabilities",
}

// Catalog 返回只读正式目录，基础 10 项与目标 11 项机器稿不作发布清单。
func Catalog() []Route {
	result := make([]Route, len(catalog))
	copy(result, catalog)
	return result
}

// CandidateOperations 返回候选操作名，供门禁断言核对。
func CandidateOperations() []string {
	result := make([]string, len(candidateOperations))
	copy(result, candidateOperations)
	return result
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 失败关闭时返回已登记依赖错误码与错误描述，不兜底假数据
// 候选默认关闭，不注册候选路由，不提级门禁
// 幂等键域绑定租户、环境、稳定调用方、操作类型与原键
// 规范化摘要不含认证头与追踪上下文
// 运行状态只由已提交事实推进，不以猜测补齐
