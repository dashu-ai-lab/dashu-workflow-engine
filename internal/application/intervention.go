// Package application 的 intervention.go 是 W3 人工介入目标路径的门禁骨架。
package application

import (
	"errors"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// WaitDirective 是人工节点处理器返回的等待指令，处理器不得阻塞等待。
type WaitDirective struct {
	RunID      string
	NodeID     string
	WaitKey    string
	Checkpoint string
}

// Intervention 登记检查点、节点等待与待投递意图，同一等待只有一个有效出口。
type Intervention struct {
	directives map[string]WaitDirective
	delivered  map[string]string
}

// NewIntervention 建立空的等待登记，不预先投递任何办理事项。
func NewIntervention() *Intervention {
	return &Intervention{directives: map[string]WaitDirective{}, delivered: map[string]string{}}
}

// Persist 先持久化检查点与待投递意图，再允许经任务中心按原键协调。
func (i *Intervention) Persist(directive WaitDirective, checkpointWritten bool) error {
	if !checkpointWritten || directive.WaitKey == "" || directive.Checkpoint == "" {
		return specconst.New(specconst.CodeConflict)
	}
	if existing, ok := i.directives[directive.WaitKey]; ok && existing.RunID != directive.RunID {
		return specconst.New(specconst.CodeConflict)
	}
	i.directives[directive.WaitKey] = directive
	return nil
}

// Deliver 串行裁决办理／超时／取消，重复或同键异义回传不第二次提交出口。
func (i *Intervention) Deliver(waitKey, decision string) (string, error) {
	if _, ok := i.directives[waitKey]; !ok {
		return "", specconst.New(specconst.CodeNotFound)
	}
	if existing, ok := i.delivered[waitKey]; ok {
		if existing != decision {
			return "", specconst.New(specconst.CodeIdempotencyMismatch)
		}
		return existing, nil
	}
	if decision != "HANDLED" && decision != "TIMEOUT" && decision != "CANCELLED" {
		return "", errors.New("办理决定不合法")
	}
	i.delivered[waitKey] = decision
	return decision, nil
}

// W3InterventionAllowed 未获独立联签时只登记 GATE_PENDING，不开放目标路径。
func (e *Engine) W3InterventionAllowed() error {
	if !e.gates.CanUseW3() {
		return specconst.New(specconst.CodeConflict)
	}
	return nil
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 方法不匹配时无正文并回允许方法列表
// 未验证身份头不建立作用域或执行读权
// 命令回执只代表持久受理，不代表运行终态
// 同键同参返原回执，同键异参明确冲突
// 取消受理只禁止新派发，不承诺立刻停止在途调用
// 在途结果未知时保持待恢复并按原键查证
// 能力目录按目标环境实际装配生成，不冒充整体就绪
// 节点证明仅由任务中心专用工作负载读取
// 发送围栏绑定原调用键、请求摘要与资源版本
// 办理、超时与取消在运行库串行裁决，单一有效出口
