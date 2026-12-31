package workflowengine

import (
	"context"
	"encoding/json"
	"time"

	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/infrastructure/postgres"
)

// SchedulerDatabase 统一注入同一个运行主库，避免租约写入和调度读回落到不同数据库。
// 生产环境只允许限权主库连接；此处不拉起进程、自行扫描或自动抢占运行。
type SchedulerDatabase interface {
	StartDatabase
	LeaseDatabase
}

// ResultWriter 在根包保留兼容入口；真正的出站契约由应用层持有。
type ResultWriter = application.ResultWriter

// PersistentScheduler 装配持久执行用例，指定运行与后台队列共用同一租约后入口。
// 它不执行图或公开 PostgreSQL 接口给用例；事务护栏仍由持久仓实现。
type PersistentScheduler struct {
	db        SchedulerDatabase
	leases    *PersistentLeases
	canResume bool
	runner    *application.PersistentRunner
}

// schedulerPort 将原持久操作接到应用端口；不改动既有事务和错误映射。
type schedulerPort struct {
	*PersistentExecution
	postgres.ClaimedRunReader
	checkpoints *PersistentCheckpoints
	pausePolicy LocalPausePolicy
}

var (
	_ application.ExecutionJournal   = schedulerPort{}
	_ application.InvocationJournal  = schedulerPort{}
	_ application.CheckpointBoundary = schedulerPort{}
)

// NewPersistentScheduler 依赖权威版本/输入源和受控成果写入端，不提供公开本地路径回退。
func NewPersistentScheduler(db SchedulerDatabase, source Source, results ResultWriter) (*PersistentScheduler, error) {
	return newScheduler(db, source, results, nil, nil, nil)
}

// NewCheckpointScheduler 使用检查点仓的同一主库；policy 为空时只恢复、不主动暂停。
func NewCheckpointScheduler(
	checkpoints *PersistentCheckpoints, source Source, results ResultWriter, policy LocalPausePolicy,
) (*PersistentScheduler, error) {
	if checkpoints == nil {
		return nil, ErrPermission
	}
	return newScheduler(checkpoints.db, source, results, checkpoints, policy, nil)
}

// newManagedScheduler 仅装配首纪元受管候选；正式宿主不会走此入口。
// 不与本地检查点恢复混用，以免缺少原外部回执时重新领取执行。
func newManagedScheduler(db SchedulerDatabase, source Source, results ResultWriter,
	adapter application.ManagedMCP,
) (*PersistentScheduler, error) {
	if adapter == nil {
		return nil, ErrPermission
	}
	return newScheduler(db, source, results, nil, nil, adapter)
}

// newScheduler 关闭装配后再暴露宿主，队列与端口不会读到尚未设置的恢复能力。
func newScheduler(db SchedulerDatabase, source Source, results ResultWriter,
	checkpoints *PersistentCheckpoints, policy LocalPausePolicy, managed application.ManagedMCP,
) (*PersistentScheduler, error) {
	if db == nil || source == nil || results == nil || policy != nil && checkpoints == nil ||
		managed != nil && checkpoints != nil {
		return nil, ErrPermission
	}
	execution, err := NewPersistentExecution(db)
	if err != nil {
		return nil, err
	}
	port := schedulerPort{PersistentExecution: execution,
		ClaimedRunReader: postgres.ClaimedRunReader{DB: db}, checkpoints: checkpoints, pausePolicy: policy}
	runner := application.NewPersistentRunner(port, port, source, results)
	if managed != nil {
		runner, err = application.NewPersistentManagedRunner(port, port, port, source, results, managed)
		if err != nil {
			return nil, err
		}
	}
	return &PersistentScheduler{db: db, leases: &PersistentLeases{store: postgres.LeaseStore{DB: db}},
		canResume: checkpoints != nil, runner: runner}, nil
}

// Execute 由受信协调调用指定运行，只用于短任务；后台队列独立续租。
func (s *PersistentScheduler) Execute(ctx context.Context, run RunCoordinate, holder string) (string, error) {
	if run.Epoch > 1 && !s.canResume {
		return "", ErrSnapshot
	}
	if _, err := s.leases.Acquire(ctx, run, holder, 30*time.Second); err != nil {
		return "", err
	}
	return s.executeClaimed(ctx, ExecutionOwner{RunCoordinate: run, OwnerRef: holder})
}

// executeClaimed 不尝试消费第二次领取资格，后台和指定运行沿用同一用例。
func (s *PersistentScheduler) executeClaimed(ctx context.Context, owner ExecutionOwner) (string, error) {
	return s.runner.ExecuteClaimed(ctx, owner)
}

// BeginResultWrite 复用原意图提交：先持久化原字节摘要，再允许尝试调用成果端。
func (p schedulerPort) BeginResultWrite(ctx context.Context, owner ExecutionOwner, output json.RawMessage) error {
	return p.beginResultWrite(ctx, owner, output)
}

// FreezeUnverifiedRun 保留原纪元和在途事实，不替原调用补造失败或成功。
func (p schedulerPort) FreezeUnverifiedRun(ctx context.Context, owner ExecutionOwner) error {
	return p.freezeUnverifiedRun(ctx, owner)
}
