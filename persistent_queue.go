package workflowengine

import (
	"context"
	"errors"
	"time"

	"dashu-ai/workflow-engine/internal/infrastructure/postgres"
)

// QueueScope 由服务端注入已分配的租户及环境。调度器不枚举跨租户运行。
type QueueScope struct {
	TenantID       string
	EnvironmentRef string
}

// PersistentQueue 每实例串行驱动一个作用域；多实例在主库按行竞争。
// 调用方管理进程生命周期。队列不授予外部资源调用权限，也不执行恢复决定。
type PersistentQueue struct {
	scheduler *PersistentScheduler
	store     postgres.QueueStore
	scope     QueueScope
	owner     string
	ttl       time.Duration
	poll      time.Duration
}

// NewPersistentQueue 绑定工作负载身份与作用域；生产部署仍应限制数据库角色。
// 租期至少 300 毫秒，为正常执行留出两次续租机会；轮询间隔用于空队列和错误退避。
func NewPersistentQueue(
	s *PersistentScheduler, scope QueueScope, owner string, ttl, poll time.Duration,
) (*PersistentQueue, error) {
	if s == nil || !isRef(scope.TenantID) || !isRef(scope.EnvironmentRef) || !isRef(owner) ||
		ttl < 300*time.Millisecond || ttl > 30*time.Second || ttl%time.Microsecond != 0 ||
		poll < 10*time.Millisecond || poll > time.Minute {
		return nil, ErrInput
	}
	return &PersistentQueue{scheduler: s, store: postgres.QueueStore{DB: s.db},
		scope: scope, owner: owner, ttl: ttl, poll: poll}, nil
}

// Serve 每轮各收口一条过期租约、到期排队项和暂停项，最多领取一条运行，不积压已领取任务。
// report 同步接收本轮错误，不能阻塞，也不能记录输入正文或票据；取消后不再开启下一轮。
func (q *PersistentQueue) Serve(ctx context.Context, report func(error)) error {
	if report == nil {
		return ErrInput
	}
	for ctx.Err() == nil {
		_, sweepErr := q.ExpireNext(ctx)
		_, deadlineErr := q.ExpireQueuedNext(ctx)
		_, waitingErr := q.ExpireWaitingNext(ctx)
		sweepErr = errors.Join(sweepErr, deadlineErr, waitingErr)
		var run RunCoordinate
		var runErr error
		if sweepErr == nil {
			run, runErr = q.RunNext(ctx)
		}
		if ctx.Err() != nil {
			break
		}
		if err := errors.Join(sweepErr, runErr); err != nil {
			report(err)
		} else if run.RunID != "" {
			continue
		}
		wait := time.NewTimer(q.poll)
		select {
		case <-ctx.Done():
			wait.Stop()
		case <-wait.C:
		}
	}
	return ctx.Err()
}

// RunNext 原子领取一条尚未截止的 QUEUED。空坐标且无错误表示本轮没有候选。
// 领取结果未知时不继续执行；如果实际已提交，由过期扫描保留原纪元并待核对。
func (q *PersistentQueue) RunNext(ctx context.Context) (RunCoordinate, error) {
	run, err := q.store.Claim(ctx, q.scope.TenantID, q.scope.EnvironmentRef,
		q.owner, q.ttl.Microseconds(), q.scheduler.canResume)
	if err != nil || run.RunID == "" {
		return run, err
	}
	work, cancel := context.WithCancel(ctx)
	owner := ExecutionOwner{RunCoordinate: run, OwnerRef: q.owner}
	done := make(chan error, 1)
	go func() { done <- q.heartbeat(work, owner, cancel) }()
	_, runErr := q.scheduler.executeClaimed(work, owner)
	cancel()
	renewErr := <-done
	// 终态或暂停已经提交时续租可能恰好看见状态改变并拒绝；不能因此改称运行失败。
	if runErr == nil || errors.Is(runErr, ErrPaused) {
		return run, nil
	}
	return run, errors.Join(runErr, renewErr)
}

// ExpireNext 只关闭已失效的租约并写待核对事件。不改变纪元，不重新排队。
func (q *PersistentQueue) ExpireNext(ctx context.Context) (RunCoordinate, error) {
	return q.store.ExpireLease(ctx, q.scope.TenantID, q.scope.EnvironmentRef)
}

// QueueDeadlineFailureCode 对应接口分册的异步排队截止，不是上游网关超时。
const QueueDeadlineFailureCode = 408001

// ExpireQueuedNext 收口未领取且已到截止的运行。不能证明尚未执行时转待核对，不判普通失败。
func (q *PersistentQueue) ExpireQueuedNext(ctx context.Context) (RunCoordinate, error) {
	return q.store.ExpireQueued(ctx, q.scope.TenantID, q.scope.EnvironmentRef, QueueDeadlineFailureCode)
}

// WaitingDeadlineFailureCode 仅描述本地安全暂停达到业务截止，不表示从未执行。
const WaitingDeadlineFailureCode = 408002

// ExpireWaitingNext 不读取或删除检查点对象，也不消费治理决定。
func (q *PersistentQueue) ExpireWaitingNext(ctx context.Context) (RunCoordinate, error) {
	return q.store.ExpireWaiting(ctx, q.scope.TenantID, q.scope.EnvironmentRef, WaitingDeadlineFailureCode)
}

// heartbeat 续租出错立即取消执行上下文；既不重新领取，也不推断数据库写入是否成功。
// 限制单次续租等待，防止卡在数据库锁上；最终节点和成果仍由锁后的数据库时间护栏兜底。
func (q *PersistentQueue) heartbeat(ctx context.Context, owner ExecutionOwner, cancel context.CancelFunc) error {
	interval := q.ttl / 3
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		attempt, stop := context.WithTimeout(ctx, interval)
		_, err := q.scheduler.leases.Renew(attempt, owner.RunCoordinate, owner.OwnerRef, q.ttl)
		stop()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			cancel()
			return err
		}
	}
}
