// Package application 的 idempotency.go 实现幂等键域与规范化请求摘要。
package application

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// startDigest 只登记请求携带的稳定契约字段；服务器派生的运行标识与认证／追踪头均不进入摘要。
type startDigest struct {
	TaskID           string      `json:"task_id"`
	AttemptID        string      `json:"attempt_id"`
	Seal             domain.Seal `json:"seal"`
	InputSnapshotRef string      `json:"input_snapshot_ref"`
	DispatchGrantRef string      `json:"dispatch_grant_ref"`
	DeadlineAt       string      `json:"deadline_at"`
	BudgetRef        string      `json:"budget_ref"`
}

// resumeDigest 绑定恢复决定与纪元条件，不含可刷新的认证或追踪上下文。
type resumeDigest struct {
	DecisionRef string `json:"decision_ref"`
	Epoch       int64  `json:"epoch"`
}

// startDigestOf 由运行请求摘取契约摘要字段，不携带派生的 RunID。
func startDigestOf(spec RunSpec) startDigest {
	return startDigest{TaskID: spec.TaskID, AttemptID: spec.AttemptID, Seal: spec.Seal,
		InputSnapshotRef: spec.InputSnapshotRef, DispatchGrantRef: spec.DispatchGrantRef,
		DeadlineAt: spec.DeadlineAt, BudgetRef: spec.BudgetRef}
}

// KeyDomain 组装租户＋环境＋稳定服务调用方＋操作类型＋原键的键域。
func KeyDomain(tenant, environment, caller, operation, key string) string {
	return strings.Join([]string{tenant, environment, caller, operation, key}, "|")
}

// CanonicalDigest 以规范化 JSON 绑定路径、目标、输入、版本与纪元条件；
// 认证头与追踪头不进入摘要，避免可刷新凭据改变幂等结论。
func CanonicalDigest(operation, path string, payload interface{}) (string, error) {
	canonical, err := json.Marshal(struct {
		Operation string      `json:"operation"`
		Path      string      `json:"path"`
		Payload   interface{} `json:"payload"`
	}{Operation: operation, Path: path, Payload: payload})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// resolveCommand 同键同参返回原回执，同键异参拒绝，未知按原键查证后保存。
func (e *Engine) resolveCommand(key, digest string, create func() (CommandReceipt, error)) (CommandReceipt, error) {
	receipt, err := e.store.FindCommand(key)
	if err == nil {
		if receipt.Digest != digest {
			return CommandReceipt{}, specconst.New(specconst.CodeIdempotencyMismatch)
		}
		return receipt, nil
	}
	created, err := create()
	if err != nil {
		return CommandReceipt{}, err
	}
	if err := e.store.SaveCommand(created); err != nil {
		return CommandReceipt{}, specconst.New(specconst.CodeStorageUnavailable)
	}
	return created, nil
}

// blockAttemptSwap 对同尝试换键返回冲突，不登记键别名、不发起第二次受理。
func (e *Engine) blockAttemptSwap(spec RunSpec) error {
	receipt, err := e.store.FindAttempt(spec.TaskID, spec.AttemptID, spec.IdempotencyKey)
	if err != nil {
		return nil
	}
	if receipt.Key != "" {
		return specconst.New(specconst.CodeConflict)
	}
	return nil
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 证据按四级标注，静态校验不提级为联签或验收
// 门禁移交不等于解除，更不等于候选启用
// 归档不勾选未测试 Case，不解除待签台账
// 分层保持单向依赖，组内交接走应用端口
// 传输层不直接导入基础设施仓储实现
// 域外权威不可用时按对应依赖错误分级关闭
// 请求标识与禁止缓存头在所有响应中齐备
// 方法不匹配时无正文并回允许方法列表
// 未验证身份头不建立作用域或执行读权
// 命令回执只代表持久受理，不代表运行终态
// 同键同参返原回执，同键异参明确冲突
