package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"dashu-ai/workflow-engine/internal/application"
)

// QueueStore 负责受信作用域内的领取与截止收口；不调度运行，也不调用外部服务。
type QueueStore struct{ DB CommandDatabase }

// Claim 在受信作用域内排他领取一条可用运行，canResume 只放开已绑定检查点的恢复候选。
// 坐标为数据库写入状态与事件后返回，调用方不能注入 run_id 或纪元。
func (s QueueStore) Claim(ctx context.Context, tenant, environment, owner string, micros int64, canResume bool,
) (application.RunCoordinate, error) {
	return s.transition(ctx, claimQueueSQL, tenant, environment, owner, micros, canResume)
}

// ExpireLease 收口一条租约过期的运行，使其转为待核对并释放旧持有者。
// 只扫描本作用域，远端结果仍未知时不会重排或重派。
func (s QueueStore) ExpireLease(ctx context.Context, tenant, environment string) (application.RunCoordinate, error) {
	return s.transition(ctx, expireQueueSQL, tenant, environment)
}

// ExpireQueued 只对从未执行的首纪元排队项写截止失败；存在成果、节点或高纪元时走待核对。
// 失败码仅在可安全收口时写入，状态、事件与失败码共用同一数据库时间与事务。
func (s QueueStore) ExpireQueued(ctx context.Context, tenant, environment string, code int,
) (application.RunCoordinate, error) {
	return s.transition(ctx, expireQueuedSQL, tenant, environment, code)
}

// ExpireWaiting 先在父行上竞争，再用后续语句重新检查调用意图等事实。
// 仅写数据库状态和事件，不读取或删除检查点对象，不消耗治理决定。
func (s QueueStore) ExpireWaiting(ctx context.Context, tenant, environment string, code int,
) (application.RunCoordinate, error) {
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return application.RunCoordinate{}, err
	}
	defer tx.Rollback(ctx)
	run := application.RunCoordinate{TenantID: tenant, EnvironmentRef: environment}
	err = tx.QueryRow(ctx, lockWaitingDeadlineSQL, tenant, environment).Scan(&run.RunID, &run.Epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return application.RunCoordinate{}, nil
	}
	if err != nil {
		return application.RunCoordinate{}, err
	}
	var seq int64
	err = tx.QueryRow(ctx, expireWaitingSQL, tenant, environment, run.RunID, run.Epoch, code).Scan(&seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return application.RunCoordinate{}, nil
	}
	if err != nil {
		return application.RunCoordinate{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return application.RunCoordinate{}, err
	}
	return run, nil
}

// transition 区分候选不存在和主库不可用；失败时不能执行猜测的运行。
func (s QueueStore) transition(ctx context.Context, sql, tenant, environment string, extra ...any,
) (application.RunCoordinate, error) {
	if err := ctx.Err(); err != nil {
		return application.RunCoordinate{}, err
	}
	args := append([]any{tenant, environment}, extra...)
	run := application.RunCoordinate{TenantID: tenant, EnvironmentRef: environment}
	err := s.DB.QueryRow(ctx, sql, args...).Scan(&run.RunID, &run.Epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return application.RunCoordinate{}, nil
	}
	if err != nil {
		return application.RunCoordinate{}, err
	}
	return run, nil
}

// 候选扫描使用语句开始时间做索引筛选，锁后仍用实际数据库时钟复核状态和截止。
// 跳过其他事务已锁行；同一租户和环境内优先处理最早受理或最早过期的可用运行。
const lockQueueSQL = `
WITH locked AS MATERIALIZED (
    SELECT run_id, tenant_id, environment_ref, execution_epoch, state, deadline_at, lease_owner_ref, lease_until
    FROM workflow_execution.workflow_run
    WHERE tenant_id=$1 AND environment_ref=$2 AND `

const lockOneQueueSQL = `
    LIMIT 1 FOR UPDATE SKIP LOCKED
), timed AS MATERIALIZED (
    SELECT locked.*,clock_timestamp() AS checked_at FROM locked
)`

// 坐标只从已同时写入状态及事件的记录返回；调用方不能注入 run_id 或纪元。
const queueResultSQL = leaseEventWriteSQL + `
SELECT c.run_id::text,c.execution_epoch FROM changed c JOIN event_written e USING (run_id)`

const claimQueueSQL = lockQueueSQL + `state='QUEUED' AND lease_until IS NULL AND deadline_at>statement_timestamp()
    AND (execution_epoch=1 OR ($5::boolean AND resume_checkpoint_id IS NOT NULL))
    ORDER BY created_at,run_id` + lockOneQueueSQL + `, claim_args AS (SELECT $3::text AS owner,$4::bigint AS ttl_us)` +
	leaseChangeSQL + claimLeaseUpdateSQL + queueResultSQL

const expireQueueSQL = lockQueueSQL + `state IN ('RUNNING','CANCELLING') AND lease_until<=statement_timestamp()
    ORDER BY lease_until,run_id` + lockOneQueueSQL + leaseChangeSQL + expireLeaseUpdateSQL + queueResultSQL

// 只把从未执行的首纪元排队项标为截止失败。旧成果意图、节点或较高纪元提示需要查证。
// 状态、失败码和事件共用数据库时间及事务，避免查询到相互矛盾的终态。
const expireQueuedSQL = lockQueueSQL + `state='QUEUED' AND lease_until IS NULL AND deadline_at<=statement_timestamp()
    ORDER BY deadline_at,run_id` + lockOneQueueSQL + `, classified AS (
    SELECT t.*, t.execution_epoch=1 AND NOT r.result_write_started AND NOT EXISTS (
        SELECT 1 FROM workflow_execution.node_execution n
        WHERE n.tenant_id=t.tenant_id AND n.environment_ref=t.environment_ref AND n.run_id=t.run_id
    ) AS never_started
    FROM timed t JOIN workflow_execution.workflow_run r USING (run_id)
    WHERE t.deadline_at<=t.checked_at
), changed AS (
    UPDATE workflow_execution.workflow_run r SET state=CASE WHEN t.never_started THEN 'FAILED'
            ELSE 'RECOVERY_REQUIRED' END,
        failure_code=CASE WHEN t.never_started THEN $3::integer END,
        event_seq=r.event_seq+1,updated_at=greatest(r.updated_at,t.checked_at)
    FROM classified t WHERE r.run_id=t.run_id
    RETURNING r.*,t.checked_at
), event_written AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,failure_code,occurred_at
    ) SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,'RUN_STATE',state,failure_code,checked_at
    FROM changed RETURNING run_id
)
SELECT c.run_id::text,c.execution_epoch FROM changed c JOIN event_written e USING (run_id)`
