package workflowengine

import (
	"context"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/infrastructure/postgres"
)

// ResumeRequest 只允许恢复已记录的检查点，不能换版本、改输入或自选下一节点。
type ResumeRequest = application.ResumeRequest

// ResumeGuard 独立验证治理决定、调用方、作用域、检查点和当前权限。
type ResumeGuard = application.ResumeGuard

// PersistentResumer 装配一次性恢复命令；执行仍由受信调度器领取新纪元后继续。
type PersistentResumer struct {
	store resumeStore
	guard ResumeGuard
}

// NewPersistentResumer 必须使用能读取相同主库和受控对象的检查点仓。
func NewPersistentResumer(checkpoints *PersistentCheckpoints, guard ResumeGuard) (*PersistentResumer, error) {
	if checkpoints == nil || guard == nil {
		return nil, ErrPermission
	}
	store := resumeStore{ResumeStore: postgres.ResumeStore{DB: checkpoints.db}, checkpoints: checkpoints}
	return &PersistentResumer{store: store, guard: guard}, nil
}

// Resume 在事务外校验治理授权与对象摘要，事务内复核同一元数据、当前状态和截止。
// 重放仍先验权，但原回执不依赖对象当前可用性；不重复消费决定或派发执行。
func (s *PersistentResumer) Resume(ctx context.Context, caller, key string, req ResumeRequest,
) (CommandReceipt, error) {
	return application.Resume(ctx, caller, key, req, commandUUID, s.guard, s.store)
}

// resumeStore 组合检查点对象验证与 PostgreSQL 命令适配，二者不共享写事务。
type resumeStore struct {
	postgres.ResumeStore
	checkpoints *PersistentCheckpoints
}

func (p resumeStore) CheckResumeSnapshot(ctx context.Context, req ResumeRequest) (checkpointRecord, error) {
	return p.checkpoints.checkResumeSnapshot(ctx, req)
}

func normalizeResumeRequest(req *ResumeRequest) bool {
	return application.NormalizeResumeRequest(req, commandUUID)
}

func (p *PersistentCheckpoints) checkResumeSnapshot(ctx context.Context, req ResumeRequest) (checkpointRecord, error) {
	r, err := postgres.ReadWaitingCheckpoint(ctx, p.db, req.Run, req.CheckpointID)
	if err != nil {
		return checkpointRecord{}, err
	}
	if _, err := p.load(ctx, r); err != nil {
		return checkpointRecord{}, err
	}
	return r, nil
}
