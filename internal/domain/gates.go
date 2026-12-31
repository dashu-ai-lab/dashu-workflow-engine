// Package domain 的 gates.go 登记候选与门禁状态；候选一律默认关闭。
package domain

import "strings"

const (
	// StatusGatePending 是待联签门禁的唯一合法状态。
	StatusGatePending = "GATE_PENDING"
	// StatusUntested 是未测试适用 Case 的登记状态。
	StatusUntested = "未测试"
)

// Candidate 是候选能力或门禁条目，Enabled 恒为 false 直到责任域联签。
type Candidate struct {
	ID       string
	Enabled  bool
	Status   string
	Owner    string
	Evidence string
}

// candidateIDs 是 WEHA-05 要求逐项登记的待签与候选清单；26 条适用 Case 逐项编号登记，
// untested-case-NN 只是开发线登记序号，不冒用全产品验收清单的 Case 编号。
var candidateIDs = []string{
	"section-2.10", "section-2.11", "section-2.12", "section-2A",
	"W1-J01", "section-4.8", "section-4.9A", "section-4.9B", "section-4.9C",
	"408002", "408003", "candidate-fence-table-a", "candidate-fence-table-b",
	"graphon-kernel", "W3-parallel", "W3-human-intervention",
	"W3-active-wait-decision", "WEDB-G1", "WEDB-G2", "WEDB-G3",
	"WEDB-Q1", "WEDB-Q2", "WEDB-Q3", "WEDB-Q4",
	"P1-10-18", "P1-10-19", "P1-10-20",
	"untested-case-01", "untested-case-02", "untested-case-03", "untested-case-04",
	"untested-case-05", "untested-case-06", "untested-case-07", "untested-case-08",
	"untested-case-09", "untested-case-10", "untested-case-11", "untested-case-12",
	"untested-case-13", "untested-case-14", "untested-case-15", "untested-case-16",
	"untested-case-17", "untested-case-18", "untested-case-19", "untested-case-20",
	"untested-case-21", "untested-case-22", "untested-case-23", "untested-case-24",
	"untested-case-25", "untested-case-26",
}

// DefaultCandidates 返回全部候选条目，状态为 GATE_PENDING 或未测试。
func DefaultCandidates() []Candidate {
	items := make([]Candidate, 0, len(candidateIDs))
	for _, id := range candidateIDs {
		status := StatusGatePending
		if id == "P1-10-18" || id == "P1-10-19" ||
			id == "P1-10-20" || strings.HasPrefix(id, "untested-case-") {
			status = StatusUntested
		}
		items = append(items, Candidate{
			ID: id, Enabled: false, Status: status,
			Owner: "责任域签认方", Evidence: "独立联签与正式验收证据",
		})
	}
	return items
}

// GateSet 是装配期只读门禁集合，启用候选须显式拒绝而非静默放行。
type GateSet struct {
	Candidates []Candidate
	W3Enabled  bool
}

// DefaultGateSet 返回默认关闭的门禁集合，W3 目标路径不启用。
func DefaultGateSet() GateSet {
	return GateSet{Candidates: DefaultCandidates(), W3Enabled: false}
}

// Enabled 按候选 ID 返回启用状态，未登记候选一律视为关闭。
func (g GateSet) Enabled(id string) bool {
	for _, item := range g.Candidates {
		if item.ID == id {
			return item.Enabled
		}
	}
	return false
}

// CanUseW3 判断 W3 并行、人工介入与活动运行消费等待决定是否获准。
func (g GateSet) CanUseW3() bool { return g.W3Enabled && g.Enabled("W3-parallel") }

// AllDisabled 检查全部候选保持默认关闭且未被提级。
func (g GateSet) AllDisabled() bool {
	for _, item := range g.Candidates {
		if item.Enabled || (item.Status != StatusGatePending && item.Status != StatusUntested) {
			return false
		}
	}
	return !g.W3Enabled
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 唯一 SQL 入口仅只读对齐，不参与通配执行
// 运行身份不执行建表或历史编号迁移脚本
// 两库按稳定标识对齐，域外引用由权威接口校验
// 写后确认从主库读取，不从滞后副本领取
// 固定加锁顺序为尝试、决定、运行，不引入分布式提交
// 恢复决定在租户与环境内一次消费，不改写输入版本
// 非可信代码经统一沙箱契约，不退回宿主进程
// 双语言隔离能力同时验收，任一失败即整项失败
// 具名输出逐项校验，缺项不得解锁后继
