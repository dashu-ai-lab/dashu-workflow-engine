package workflowengine

import (
	"context"

	"kaiwu-ai/workflow-engine/internal/infrastructure/postgres"
)

// LoadProgress 只从当前租约已绑定的检查点读回对象。领域前缀检查由应用用例执行。
func (p schedulerPort) LoadProgress(ctx context.Context, owner ExecutionOwner) (localProgress, error) {
	if p.checkpoints == nil {
		return localProgress{}, ErrSnapshot
	}
	record, err := postgres.ReadClaimedCheckpoint(ctx, p.checkpoints.db, owner.RunCoordinate, owner.OwnerRef)
	if err != nil {
		return localProgress{}, err
	}
	progress, err := p.checkpoints.load(ctx, record)
	if err != nil {
		return localProgress{}, ErrSnapshot
	}
	return progress, nil
}

// PauseAtBoundary 只在持久节点成功后调用。返回 ErrPaused 表示检查点与等待状态已提交。
func (p schedulerPort) PauseAtBoundary(
	ctx context.Context, owner ExecutionOwner, d Dispatch, nodeID string, progress localProgress,
) error {
	if p.pausePolicy == nil {
		return nil
	}
	pause, err := p.pausePolicy.PauseAfter(ctx, owner.RunCoordinate, nodeID)
	if err != nil || !pause {
		return err
	}
	if err := p.checkpoints.pause(ctx, owner, d, progress); err != nil {
		return err
	}
	return ErrPaused
}
