package postgres

import (
	"context"

	"dashu-ai/workflow-engine/internal/application"
)

// BeginResultWrite 将原字节摘要与唯一写入意图同时提交。
// 与取消共用父行锁，确保取消后旧持有者不能获得新的成果写入许可。
func (s ExecutionStore) BeginResultWrite(ctx context.Context, owner application.ExecutionOwner, digest string) error {
	_, err := s.write(ctx, owner, beginResultWriteSQL, digest)
	return err
}

// 标记仅证明可能已写入，不能用作成果或成功见证；业务可见事件留到终态事务。
const beginResultWriteSQL = activeExecutionSQL + `
marked AS (
    UPDATE workflow_execution.workflow_run r SET result_write_started=true, result_write_digest=$6,
        updated_at=greatest(r.updated_at,a.checked_at)
    FROM active a WHERE r.run_id=a.run_id AND NOT a.result_write_started
    RETURNING r.run_id
)
SELECT run_id::text FROM marked`

// freezeUnverifiedRun 只从当前有效租约收口，不发布成果，也不推进纪元。
// 保留已完成的节点事实，供后续按原运行坐标与检查点或成果端对账。
func (s ExecutionStore) FreezeUnverifiedRun(ctx context.Context, owner application.ExecutionOwner) error {
	_, err := s.write(ctx, owner, freezeUnverifiedRunSQL)
	return err
}

// 待核对状态和事件原子提交；没有成果引用时不生成 RESULT_AVAILABLE。
const freezeUnverifiedRunSQL = activeExecutionSQL + `
run_changed AS (
    UPDATE workflow_execution.workflow_run r
    SET state='RECOVERY_REQUIRED', lease_owner_ref=NULL, lease_until=NULL, event_seq=r.event_seq+1,
        updated_at=greatest(r.updated_at,a.checked_at)
    FROM active a WHERE r.run_id=a.run_id
    RETURNING r.*, a.checked_at
), written AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id, environment_ref, run_id, event_seq, execution_epoch, kind, state, occurred_at
    )
    SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,'RUN_STATE',state,checked_at
    FROM run_changed RETURNING run_id, event_seq
)
SELECT r.run_id::text FROM run_changed r JOIN written w ON w.run_id=r.run_id AND w.event_seq=r.event_seq`

// FinishRun 复核节点和调用的终态，但不判断 DSL 的计划是否完整。
// 已知成功的成果引用与最终状态同时提交；在途或未对账调用会阻止普通终态生成。
func (s ExecutionStore) FinishRun(ctx context.Context, owner application.ExecutionOwner,
	state, resultRef string, failureCode *int,
) error {
	_, err := s.write(ctx, owner, finishRunSQL, state, resultRef, failureCode)
	return err
}

// 终态、成果引用、事件水位与事件同事务提交。不让历史未知调用由于更换纪元而消失。
// 节点完成前必须处理在途意图；不会为普通失败发布成果。成功时先发成果记录，再发终态事件。
const finishRunSQL = activeExecutionSQL + `
run_changed AS (
    UPDATE workflow_execution.workflow_run r
    SET state=$6, result_ref=NULLIF($7::text,''), failure_code=$8::integer,
        lease_owner_ref=NULL, lease_until=NULL,
        updated_at=greatest(r.updated_at,a.checked_at),
        event_seq=r.event_seq+CASE WHEN $6='SUCCEEDED' THEN 2 ELSE 1 END
    FROM active a
    WHERE r.run_id=a.run_id AND (($6='SUCCEEDED') = a.result_write_started) AND NOT EXISTS (
        SELECT 1 FROM workflow_execution.node_execution n
        WHERE n.tenant_id=a.tenant_id AND n.environment_ref=a.environment_ref AND n.run_id=a.run_id
          AND (n.state NOT IN ('FAILED','SUCCEEDED','SKIPPED','CANCELLED')
               OR ($6='SUCCEEDED' AND n.execution_epoch=a.execution_epoch AND n.state IN ('FAILED','CANCELLED')))
    ) AND NOT EXISTS (
        SELECT 1 FROM workflow_execution.node_invocation i
        WHERE i.tenant_id=a.tenant_id AND i.environment_ref=a.environment_ref AND i.run_id=a.run_id
          AND i.state NOT IN ('CONFIRMED','NOT_SENT')
    ) AND ($6='FAILED' OR EXISTS (
        SELECT 1 FROM workflow_execution.node_execution n
        WHERE n.tenant_id=a.tenant_id AND n.environment_ref=a.environment_ref AND n.run_id=a.run_id
          AND n.execution_epoch=a.execution_epoch AND n.state='SUCCEEDED'
    ))
    RETURNING r.*, a.checked_at
), written AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id, environment_ref, run_id, event_seq, execution_epoch, kind, state, evidence_ref, occurred_at,
        failure_code
    )
    SELECT tenant_id,environment_ref,run_id,event_seq-1,execution_epoch,
           'RESULT_AVAILABLE',NULL,result_ref,checked_at,NULL
    FROM run_changed WHERE state='SUCCEEDED'
    UNION ALL
    SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,'RUN_STATE',state,NULL,checked_at,failure_code
    FROM run_changed
    RETURNING run_id, event_seq
)
SELECT r.run_id::text FROM run_changed r JOIN written w ON w.run_id=r.run_id AND w.event_seq=r.event_seq`
