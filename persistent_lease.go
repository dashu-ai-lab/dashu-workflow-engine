package workflowengine

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/infrastructure/postgres"
)

// LeaseDatabase 接受工作流独立主库上的单语句写入，不能接只读副本。
// 生产接入应使用显式注入的最小权限连接池。此处不从环境读取数据库配置。
type LeaseDatabase interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// RunCoordinate 是调度器从获准队列上下文中取得的运行坐标。
// 旧纪元不得领取或驱动做过恢复的运行，范围不匹配不暴露隐藏行是否存在。
type RunCoordinate = application.RunCoordinate

// LeaseView 仅在引擎内部传递。OwnerRef 为空表示没有可继续使用的租约。
// LeaseUntil 使用数据库给出的截止时刻；外部授权、额度和实际调用准入仍需单独核验。
type LeaseView struct {
	RunID      string
	State      State
	Epoch      int64
	EventSeq   int64
	OwnerRef   string
	LeaseUntil *time.Time
}

// PersistentLeases 只提供运行租约与对应状态写入，不连接内存 Executor。
// 这是受信调度器的持久化边界，而不是对外路由或任意调用者可见的权限入口。
type PersistentLeases struct{ store postgres.LeaseStore }

// NewPersistentLeases 要求显式提供数据库端口。
func NewPersistentLeases(db LeaseDatabase) (*PersistentLeases, error) {
	if db == nil {
		return nil, ErrPermission
	}
	return &PersistentLeases{store: postgres.LeaseStore{DB: db}}, nil
}

// Acquire 只领取 QUEUED；运行进入待核对后不能用领取机制重新派发。
// 与事件一起提交后才对调用方交付，此时仍须检查节点授权才可出站。
func (r *PersistentLeases) Acquire(
	ctx context.Context, run RunCoordinate, owner string, ttl time.Duration,
) (LeaseView, error) {
	if !validLeaseInput(run, owner, ttl) {
		return LeaseView{}, ErrInput
	}
	v, err := r.store.Acquire(ctx, run, owner, ttl.Microseconds())
	return LeaseView(v), err
}

// Renew 只允许当前活动且未过期的精确持有者续租；必须重新领取的情况不自动回退。
// 续租仅更新控制信息，且不向业务状态事件流加入重复的 RUNNING。
func (r *PersistentLeases) Renew(
	ctx context.Context, run RunCoordinate, owner string, ttl time.Duration,
) (LeaseView, error) {
	if !validLeaseInput(run, owner, ttl) {
		return LeaseView{}, ErrInput
	}
	v, err := r.store.Renew(ctx, run, owner, ttl.Microseconds())
	return LeaseView(v), err
}

// Expire 由受信协调器处理已到期的 RUNNING/CANCELLING，不检查或重发外部调用。
// 仅停止当前租约、写待核对事实；权威恢复决定获批后，由独立恢复事务推进纪元。
func (r *PersistentLeases) Expire(ctx context.Context, run RunCoordinate) (LeaseView, error) {
	if !validRunCoordinate(run) {
		return LeaseView{}, ErrInput
	}
	v, err := r.store.Expire(ctx, run)
	return LeaseView(v), err
}

// 限制租期避免调用方无界占有。毫秒及以下精度由协议显式转成整数微秒，
// Postgres 再以数据库时间和任务截止取较早值，不使用应用机的本地时钟。
func validLeaseInput(run RunCoordinate, owner string, ttl time.Duration) bool {
	return validRunCoordinate(run) && isRef(owner) && ttl >= time.Millisecond &&
		ttl <= 30*time.Second && ttl%time.Microsecond == 0
}

func validRunCoordinate(run RunCoordinate) bool {
	var id pgtype.UUID
	return run.Epoch > 0 && isRef(run.TenantID) && isRef(run.EnvironmentRef) &&
		isRef(run.RunID) && id.Scan(run.RunID) == nil
}
