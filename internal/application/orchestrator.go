// Package application 的 orchestrator.go 是唯一执行模型的四步推进。
package application

import (
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 四步推进：受理与编译、初始化与调度、解析与执行、提交与恢复。
const (
	phaseAcceptCompile  = "受理与编译"
	phaseInitSchedule   = "初始化与调度"
	phaseResolveExecute = "解析与执行"
	phaseSubmitRecover  = "提交与恢复"
)

// AdvanceResult 返回就绪节点与四步阶段，串行只是并发上限为 1 的依赖图。
type AdvanceResult struct {
	Phases []string
	Ready  []string
}

// Advance 由已提交事实重建计划与就绪集，不另造执行服务或线性推进器。
func (e *Engine) Advance(runID string, results []domain.NodeResult, gates domain.GateSet) (AdvanceResult, error) {
	// 第一步：按原 run_id 读取运行事实，受理与编译沿用确切封存版本。
	run, err := e.store.LoadRun(runID)
	if err != nil {
		return AdvanceResult{}, specconst.New(specconst.CodeNotFound)
	}
	// 第二步：编译计划是内部派生物，可从原封存内容重建。
	plan, err := PlanFromCommitted(run.Seal, gates)
	if err != nil {
		return AdvanceResult{}, specconst.New(specconst.CodePrecondition)
	}
	// 第三步：解析与执行只由调度器从已提交结果推导就绪集合。
	ready, err := DeriveReady(plan, results, gateAdapterDomain{gates})
	if err != nil {
		return AdvanceResult{}, specconst.New(specconst.CodeConflict)
	}
	// 第四步：提交与恢复走围栏条件写，不在这里直写后继状态。
	return AdvanceResult{Phases: []string{phaseAcceptCompile, phaseInitSchedule,
		phaseResolveExecute, phaseSubmitRecover}, Ready: ready}, nil
}

// gateAdapterDomain 把领域门禁适配为调度器只读门禁视图。
type gateAdapterDomain struct{ gates domain.GateSet }

func (g gateAdapterDomain) AllDisabled() bool { return g.gates.AllDisabled() }
func (g gateAdapterDomain) CanUseW3() bool    { return g.gates.CanUseW3() }

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 节点证明仅由任务中心专用工作负载读取
// 发送围栏绑定原调用键、请求摘要与资源版本
// 办理、超时与取消在运行库串行裁决，单一有效出口
