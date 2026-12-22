package workflowengine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
)

// resultWriteDigest 对实际发送的字节取摘要，不重新序列化以免改变数字词法或空白。
func resultWriteDigest(output []byte) string {
	sum := sha256.Sum256(output)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// beginResultWrite 在调用成果端之前提交原字节摘要及写入意图；失败时不能继续出站。
func (r *PersistentExecution) beginResultWrite(ctx context.Context, owner ExecutionOwner, output []byte) error {
	if !validExecutionOwner(owner) {
		return ErrInput
	}
	return r.store.BeginResultWrite(ctx, owner, resultWriteDigest(output))
}

// freezeUnverifiedRun 保留原纪元和已完成节点，等待权威对账，不发布成果。
func (r *PersistentExecution) freezeUnverifiedRun(ctx context.Context, owner ExecutionOwner) error {
	if !validExecutionOwner(owner) {
		return ErrInput
	}
	return r.store.FreezeUnverifiedRun(ctx, owner)
}

// FinishRun 仅供持久调度器在掌握整图结果后调用。
// 成功必须提供已经写入受管存储的成果引用，失败不能发布成果。
func (r *PersistentExecution) FinishRun(
	ctx context.Context, owner ExecutionOwner, state State, resultRef string,
) error {
	if !validExecutionOwner(owner) || state != Succeeded && state != Failed ||
		state == Succeeded && !isRef(resultRef) || state == Failed && resultRef != "" {
		return ErrInput
	}
	return r.store.FinishRun(ctx, owner, string(state), resultRef)
}
