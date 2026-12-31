package postgres

import (
	"context"
	"time"

	"dashu-ai/workflow-engine/internal/application"
)

// LeaseView 是一次数据库租约操作的提交结果，不提供资源调用许可。
type LeaseView struct {
	RunID      string
	State      application.State
	Epoch      int64
	EventSeq   int64
	OwnerRef   string
	LeaseUntil *time.Time
}

// LeaseStore 只从运行主库读回已提交的租约及对应状态，不尝试重派未知调用。
type LeaseStore struct{ DB RowQuerier }

// Acquire 只接管 QUEUED 运行的单次执行资格，不做资源调用许可。
// 已运行或待核对的记录不接管，避免上游已收到调用后重复派发。
func (s LeaseStore) Acquire(ctx context.Context, r application.RunCoordinate, owner string, micros int64,
) (LeaseView, error) {
	return s.change(ctx, claimLeaseSQL, r, owner, micros)
}

// Renew 只延长仍由原持有者运行且未过期的租约，不缩短租约、不越过运行截止。
// 纪元、状态或持有者不符时无写入，旧执行者不能借此重新获得资格。
func (s LeaseStore) Renew(ctx context.Context, r application.RunCoordinate, owner string, micros int64,
) (LeaseView, error) {
	return s.change(ctx, renewLeaseSQL, r, owner, micros)
}

// Expire 把已过期租约转为待核对并清理持有者；不把超时解释为取消或失败。
// 远端结果可能仍未知，保留原纪元供之后按原键查证。
func (s LeaseStore) Expire(ctx context.Context, r application.RunCoordinate) (LeaseView, error) {
	return s.change(ctx, expireLeaseSQL, r)
}

// change 统一隐藏作用域不符与写护栏未命中。通信错误不证明事务没有提交。
func (s LeaseStore) change(ctx context.Context, sql string, r application.RunCoordinate, extra ...any,
) (LeaseView, error) {
	args := append([]any{r.TenantID, r.EnvironmentRef, r.RunID, r.Epoch}, extra...)
	var v LeaseView
	var state string
	err := s.DB.QueryRow(ctx, sql, args...).Scan(&v.RunID, &state, &v.Epoch,
		&v.EventSeq, &v.OwnerRef, &v.LeaseUntil)
	if err != nil {
		return LeaseView{}, WriteError(err)
	}
	v.State = application.State(state)
	return v, nil
}

// 先锁定目标行，再读取数据库时钟。不能用事务开始时间判断租约：
// 请求等待锁时租约可能已过期，读取过早会误允许旧持有者续租。
// 锁定查询包含作用域和纪元；下面的更新只使用锁定结果进行条件判定。
const lockLeaseSQL = `
WITH locked AS MATERIALIZED (
    SELECT run_id, tenant_id, environment_ref, execution_epoch, state, deadline_at, lease_owner_ref, lease_until
    FROM workflow_execution.workflow_run
    WHERE tenant_id = $1 AND environment_ref = $2 AND run_id = $3 AND execution_epoch = $4
    FOR UPDATE
), timed AS MATERIALIZED (
    SELECT locked.*, clock_timestamp() AS checked_at FROM locked
)`

const leaseChangeSQL = `, changed AS (`

// claimLeaseSQL 不接管已运行或待核对的记录，防止上游已收到调用后重复派发。
// 本次只消耗 QUEUED 的单次执行资格；只有以后独立的恢复事务能推进纪元。
const claimLeaseSQL = lockLeaseSQL + `, claim_args AS (SELECT $5::text AS owner, $6::bigint AS ttl_us)` +
	leaseChangeSQL + claimLeaseUpdateSQL + leaseEventSQL

const claimLeaseUpdateSQL = `
    UPDATE workflow_execution.workflow_run r
    SET state = 'RUNNING', lease_owner_ref = a.owner,
        lease_until = least(t.deadline_at, t.checked_at + a.ttl_us * interval '1 microsecond'),
        event_seq = r.event_seq + 1, updated_at = greatest(r.updated_at, t.checked_at)
    FROM timed t CROSS JOIN claim_args a
    WHERE r.run_id = t.run_id AND t.state = 'QUEUED' AND t.deadline_at > t.checked_at
      AND t.lease_owner_ref IS NULL AND t.lease_until IS NULL
    RETURNING r.*, t.checked_at
`

// renewLeaseSQL 不能把短周期续租误用为缩短租约，也不能续过运行截止。
// 状态、纪元和持有者不同或者锁后已过期时，这条语句不产生任何写入。
const renewLeaseSQL = lockLeaseSQL + leaseChangeSQL + `
    UPDATE workflow_execution.workflow_run r
    SET lease_until = least(
            t.deadline_at, greatest(t.lease_until, t.checked_at + $6::bigint * interval '1 microsecond')
        ),
        updated_at = greatest(r.updated_at, t.checked_at)
    FROM timed t
    WHERE r.run_id = t.run_id AND t.state = 'RUNNING' AND t.lease_owner_ref = $5
      AND t.lease_until > t.checked_at AND t.deadline_at > t.checked_at
    RETURNING r.*
)
SELECT run_id::text, state, execution_epoch, event_seq, lease_owner_ref::text, lease_until FROM changed`

// expireLeaseSQL 不把租约超时解释为已取消或已失败；远端结果可能仍未知。
// 保持原纪元用于查证并清理租约，让旧执行者立即失去通过后续写护栏的资格。
const expireLeaseSQL = lockLeaseSQL + leaseChangeSQL + expireLeaseUpdateSQL + leaseEventSQL

const expireLeaseUpdateSQL = `
    UPDATE workflow_execution.workflow_run r
    SET state = 'RECOVERY_REQUIRED', lease_owner_ref = NULL, lease_until = NULL,
        event_seq = r.event_seq + 1, updated_at = greatest(r.updated_at, t.checked_at)
    FROM timed t
    WHERE r.run_id = t.run_id AND t.state IN ('RUNNING','CANCELLING')
      AND t.lease_until <= t.checked_at
    RETURNING r.*, t.checked_at
`

// leaseEventSQL 与状态写入共享单条原子语句。当事件约束被拒绝，
// 状态、租约和事件水位一并回滚；调用者不会收到看似成功的租约。
const leaseEventSQL = leaseEventWriteSQL + `
SELECT c.run_id::text, c.state, c.execution_epoch, c.event_seq, coalesce(c.lease_owner_ref::text,''), c.lease_until
FROM changed c JOIN event_written e USING (run_id)`

const leaseEventWriteSQL = `
), event_written AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id, environment_ref, run_id, event_seq, execution_epoch, kind, state, occurred_at
    )
    SELECT tenant_id, environment_ref, run_id, event_seq, execution_epoch, 'RUN_STATE', state, checked_at FROM changed
    RETURNING run_id
)`
