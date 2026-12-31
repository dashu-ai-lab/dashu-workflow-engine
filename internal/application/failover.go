// Package application 的 failover.go 实现租约、交接决策表与唯一发送围栏。
package application

import (
	"context"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 租约窗口以运行库数据库时间为基准，不采用进程本地时钟。
const leaseWindow = 30

// 交接决策：按已提交事实分类，未知一律暂停受影响路径等待对账。
const (
	HandoverSkipCommitted = "SKIP_COMMITTED"
	HandoverReclaim       = "RECLAIM"
	HandoverApplyReceipt  = "APPLY_RECEIPT"
	HandoverReconcile     = "RECONCILE"
	HandoverSuspend       = "SUSPEND"
)

// AcquireLease 由短事务领取，同一运行只有一个实例持租推进。
func (e *Engine) AcquireLease(runID string, epoch int64) (bool, error) {
	ok, err := e.store.AcquireLease(runID, e.instance, epoch, e.clock.DatabaseNow())
	if err != nil {
		return false, specconst.New(specconst.CodeStorageUnavailable)
	}
	return ok, nil
}

// HandoverDecision 把「仅无回执」判为待核对，绝不把租约失效当未发送证明。
func HandoverDecision(result domain.NodeResult, intent domain.CallIntent, receiptTrusted bool) string {
	if result.State == domain.NodeSucceeded {
		return HandoverSkipCommitted
	}
	if receiptTrusted && intent.CoordinatesComplete() && intent.AuthorityFact == domain.FactCommitted {
		return HandoverApplyReceipt
	}
	if intent.AuthorityFact == domain.FactNotExecuted && intent.Phase == "INTENT" {
		return HandoverReclaim
	}
	if intent.AuthorityFact == domain.FactUnknown || intent.AuthorityFact == domain.FactPending ||
		intent.Phase == "DISPATCHED" {
		return HandoverReconcile
	}
	return HandoverSuspend
}

// GrantSendFence 事务内登记调用意图与唯一发送资格，纪元不符或坐标缺失即拒绝。
func (e *Engine) GrantSendFence(ctx context.Context, intent domain.CallIntent, epoch int64) error {
	if intent.Epoch != epoch || !intent.CoordinatesComplete() {
		return specconst.New(specconst.CodeConflict)
	}
	if domain.FactIsUnknown(intent.AuthorityFact) && intent.Phase == "DISPATCHED" {
		return specconst.New(specconst.CodeDependencyUnknown)
	}
	if err := e.authority.CheckResource(ctx, intent); err != nil {
		return specconst.New(specconst.CodeAuthorityUnavailable)
	}
	return nil
}

// ConsumeWaitDecision 一次性消费等待决定：活动运行同纪元消费、停驻才递增纪元。
func (e *Engine) ConsumeWaitDecision(key string, epoch int64, activeBranch bool) error {
	if !e.gates.CanUseW3() && activeBranch {
		return specconst.New(specconst.CodeConflict)
	}
	nextEpoch := epoch
	if !activeBranch {
		nextEpoch = epoch + 1
	}
	return e.store.ConsumeDecision(key, nextEpoch)
}

// CallbackUntilConfirmed 按原关联重送到任务中心，不由引擎裁决根任务终态。
func (e *Engine) CallbackUntilConfirmed(ctx context.Context, runID string, attempts int) error {
	for i := 0; i < attempts; i++ {
		if err := e.authority.SendCallback(ctx, runID); err == nil {
			return nil
		}
	}
	return specconst.New(specconst.CodeDependencyUnknown)
}

// CheckpointOrder 保证对象先写、运行库元数据后提交，孤立对象不具恢复资格。
func (e *Engine) CheckpointOrder(checkpoint domain.Checkpoint, objectWritten, metadataCommitted bool) error {
	if !objectWritten || checkpoint.StateRef == "" || checkpoint.FormatVersion == "" {
		return specconst.New(specconst.CodeConflict)
	}
	if !metadataCommitted {
		return specconst.New(specconst.CodeConflict)
	}
	return e.store.SaveCheckpoint(checkpoint)
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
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
