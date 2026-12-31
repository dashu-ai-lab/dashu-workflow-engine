// Package domain 的 state.go 定义状态机、五档事实与恢复裁决不变量。
package domain

// terminalStates 是终态集合，终态不允许恢复或再派发。
var terminalStates = map[string]bool{
	StateSucceeded: true, StateFailed: true, StateCancelled: true,
}

// allowedTransitions 是唯一状态迁移表，取消只从可取消状态进入 CANCELLING。
var allowedTransitions = map[string]map[string]bool{
	StateQueued: {StateRunning: true, StateCancelling: true},
	StateRunning: {StateWaiting: true, StateCancelling: true, StateRecoveryRequired: true,
		StateSucceeded: true, StateFailed: true},
	StateWaiting:          {StateRunning: true, StateCancelling: true},
	StateCancelling:       {StateCancelled: true, StateRecoveryRequired: true},
	StateRecoveryRequired: {StateRunning: true, StateCancelling: true},
}

// IsTerminal 判断状态是否为终态。
func IsTerminal(state string) bool { return terminalStates[state] }

// CanTransition 校验状态迁移，禁止从终态恢复或凭超时合成终态。
func CanTransition(from, to string) bool {
	if IsTerminal(from) {
		return false
	}
	return allowedTransitions[from][to]
}

// CanAcceptCancel 判断当前状态是否允许受理取消命令。
func CanAcceptCancel(state string) bool {
	return state == StateQueued || state == StateRunning ||
		state == StateWaiting || state == StateRecoveryRequired
}

// FactAllowsCommit 只让 COMMITTED 或已永久关闭原键的 NOT_EXECUTED 推进。
func FactAllowsCommit(fact string, closedByAuthority bool) bool {
	if fact == FactCommitted {
		return true
	}
	return fact == FactNotExecuted && closedByAuthority
}

// FactIsUnknown 判断事实是否必须显式待核对，不得补造回执。
func FactIsUnknown(fact string) bool {
	return fact == FactPending || fact == FactUnknown || fact == ""
}

// CanEnterWaiting 仅无其他可执行或在途工作时允许停驻。
func CanEnterWaiting(readyCount, inFlightCount int) bool {
	return readyCount == 0 && inFlightCount == 0
}

// CanResume 只允许安全 WAITING 恢复，RECOVERY_REQUIRED 必须按原键查证。
func CanResume(state string) bool { return state == StateWaiting }

// CanCancelFinal 仅在已阻断后续派发且确认在途结果可处理时进入 CANCELLED。
func CanCancelFinal(dispatchBlocked, inFlightReconciled bool) bool {
	return dispatchBlocked && inFlightReconciled
}

// EpochAdvances 要求执行纪元严格递增，不回退、不复用旧授权。
func EpochAdvances(oldEpoch, newEpoch int64) bool { return newEpoch > oldEpoch }

// LeaseHolds 以运行库数据库时间判定租约，旧实例不得提交推进。
func LeaseHolds(now, expiresAt int64, owner, expectedOwner string, epoch, currentEpoch int64) bool {
	return now < expiresAt && owner != "" && owner == expectedOwner && epoch == currentEpoch
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 分层保持单向依赖，组内交接走应用端口
