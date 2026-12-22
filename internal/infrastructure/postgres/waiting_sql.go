package postgres

// 暂停没有活动租约，需要独立截止扫描。候选锁与取消、恢复共享同一父行。
const lockWaitingDeadlineSQL = `SELECT run_id::text,execution_epoch
FROM workflow_execution.workflow_run WHERE tenant_id=$1 AND environment_ref=$2
  AND state='WAITING' AND deadline_at<=statement_timestamp()
ORDER BY deadline_at,run_id LIMIT 1 FOR UPDATE SKIP LOCKED`

// 只认可原纪元最后一个本地检查点及已结束前缀。异常历史不按普通超时收口。
// 锁后重新取数据库时钟；不改变节点状态、检查点、调用事实或执行纪元。
const expireWaitingSQL = `WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS checked_at), classified AS (
    SELECT r.run_id,t.checked_at, r.lease_until IS NULL AND r.result_ref IS NULL AND NOT r.result_write_started
        AND EXISTS (
            SELECT 1 FROM workflow_execution.run_checkpoint c
            WHERE c.tenant_id=r.tenant_id AND c.environment_ref=r.environment_ref AND c.run_id=r.run_id
              AND c.execution_epoch=r.execution_epoch AND c.definition_digest=r.definition_digest
              AND c.engine_schema_version='local-dag-v1' AND c.checkpoint_seq=r.event_seq-1
        ) AND NOT EXISTS (
            SELECT 1 FROM workflow_execution.node_invocation i
            WHERE i.tenant_id=r.tenant_id AND i.environment_ref=r.environment_ref AND i.run_id=r.run_id
        ) AND EXISTS (
            SELECT 1 FROM workflow_execution.node_execution n
            WHERE n.tenant_id=r.tenant_id AND n.environment_ref=r.environment_ref AND n.run_id=r.run_id
        ) AND NOT EXISTS (
            SELECT 1 FROM workflow_execution.node_execution n
            WHERE n.tenant_id=r.tenant_id AND n.environment_ref=r.environment_ref AND n.run_id=r.run_id
              AND n.state NOT IN ('SUCCEEDED','SKIPPED')
        ) AS safe
    FROM workflow_execution.workflow_run r CROSS JOIN tick t
    WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3 AND r.execution_epoch=$4
      AND r.state='WAITING' AND r.deadline_at<=t.checked_at
), changed AS (
    UPDATE workflow_execution.workflow_run r SET state=CASE WHEN c.safe THEN 'FAILED' ELSE 'RECOVERY_REQUIRED' END,
        failure_code=CASE WHEN c.safe THEN $5::integer END, lease_owner_ref=NULL,lease_until=NULL,
        event_seq=r.event_seq+1,updated_at=greatest(r.updated_at,c.checked_at)
    FROM classified c WHERE r.run_id=c.run_id RETURNING r.*,c.checked_at
), events AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,failure_code,occurred_at
    ) SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,'RUN_STATE',state,failure_code,checked_at
      FROM changed RETURNING run_id,event_seq
)
SELECT c.event_seq FROM changed c JOIN events e USING (run_id,event_seq)`
