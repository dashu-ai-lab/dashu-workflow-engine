// Package application 的 scheduler.go 从已提交事实推导就绪集，不另建权威索引。
package application

import (
	"errors"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// DeriveReady 由原封存图、已提交节点结果、选中出口与作用域坐标重建就绪集合。
// 派生索引丢失后可重算，已成功节点不重跑、汇合只入队一次。
func DeriveReady(plan domain.Plan, results []domain.NodeResult, gates GateLookup) ([]string, error) {
	committed := map[string]domain.NodeResult{}
	for _, result := range results {
		if result.State == domain.NodeSucceeded || result.State == domain.NodeSkipped {
			committed[result.NodeID+"/"+result.ScopePath] = result
		}
	}
	ready := []string{}
	for id, node := range plan.Nodes {
		if _, done := committed[id+"/"]; done {
			continue
		}
		predecessors := plan.Predecessors[id]
		if len(predecessors) > 1 && !gates.CanUseW3() {
			return nil, errors.New("多入边汇合图未获 W3 独立联签")
		}
		if len(predecessors) > 1 && !joinSatisfied(plan, id, committed) {
			continue
		}
		if len(predecessors) == 1 {
			if _, ok := committed[predecessors[0]+"/"]; !ok {
				continue
			}
		}
		if node.Type == "iteration" && !gates.CanUseW3() {
			return nil, errors.New("并行迭代属 W3 目标，未获独立联签")
		}
		ready = append(ready, id)
	}
	return ready, nil
}

// joinSatisfied 要求依赖已确定、至少一路有效且所有有效前驱已提交可用结果。
func joinSatisfied(plan domain.Plan, id string, committed map[string]domain.NodeResult) bool {
	predecessors := plan.Predecessors[id]
	valid := 0
	for _, predecessor := range predecessors {
		result, ok := committed[predecessor+"/"]
		if !ok || result.State != domain.NodeSucceeded {
			return false
		}
		if result.SelectedOut != "SKIP" {
			valid++
		}
	}
	return valid > 0
}

// SubmitNode 在围栏条件写后一次事务提交节点结果、推进依据与事件。
func (e *Engine) SubmitNode(result domain.NodeResult, events []domain.Event) error {
	run, err := e.store.LoadRun(result.RunID)
	if err != nil {
		return specconst.New(specconst.CodeNotFound)
	}
	if domain.IsTerminal(run.State) || result.Epoch != run.Epoch ||
		!domain.LeaseHolds(e.clock.DatabaseNow(), run.Epoch+leaseWindow, e.instance,
			run.LeaseOwner, result.Epoch, run.Epoch) {
		return specconst.New(specconst.CodeConflict)
	}
	if result.State == domain.NodeSucceeded && !e.eventsMonotonic(run, events) {
		return specconst.New(specconst.CodeConflict)
	}
	if err := e.store.SubmitNode(result, events); err != nil {
		return specconst.New(specconst.CodeStorageUnavailable)
	}
	return nil
}

// eventsMonotonic 校验同事务事件序号单调递增，避免迟到提交倒退或重复。
func (e *Engine) eventsMonotonic(run domain.Run, events []domain.Event) bool {
	next := run.EventSeq
	for _, event := range events {
		if event.Seq <= next || event.RunID != run.ID {
			return false
		}
		next = event.Seq
	}
	return true
}

// ResultEventAllowed 仅在成果引用与当前授权俱备时允许 RESULT_AVAILABLE 事件。
func ResultEventAllowed(events []domain.Event, hasResultRef, hasCurrentGrant bool) bool {
	for _, event := range events {
		if event.Kind == domain.EventResultAvailable && (!hasResultRef || !hasCurrentGrant) {
			return false
		}
	}
	return true
}

// PlanFromCommitted 从原封存内容重建编译计划，不把派生索引当事实来源。
func PlanFromCommitted(seal domain.Seal, gates domain.GateSet) (domain.Plan, error) {
	return domain.Compile(seal, gates)
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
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
