package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"dashu-ai/workflow-engine/internal/application"
)

// ExecutionStore 提交可信调度器已校验的节点和调用命令，不负责资源授权。
// 所有入口共用父运行锁；即使节点分属不同执行器，也不能绕过运行级的取消和终态护栏。
type ExecutionStore struct{ DB TransactionStarter }

func (s ExecutionStore) OpenNode(ctx context.Context, owner application.ExecutionOwner,
	id, nodeID, state string,
) (string, error) {
	return s.write(ctx, owner, openNodeSQL, id, nodeID, state)
}

func (s ExecutionStore) RecordIntent(ctx context.Context, owner application.ExecutionOwner,
	nodeID string, v application.InvocationIntent,
) (string, error) {
	return s.write(ctx, owner, intentSQL, nodeID, v.InvocationID, v.AuthorizationRef,
		v.ResourceVersionRef, v.Action, v.ToolRef, v.RequestDigest, v.IdempotencyKey)
}

func (s ExecutionStore) MarkDispatched(ctx context.Context, owner application.ExecutionOwner,
	nodeID, invocationID string,
) error {
	_, err := s.write(ctx, owner, dispatchInvocationSQL, nodeID, invocationID)
	return err
}

// RecordUnknown 保留原调用标识；不在此分配新尝试或生成重试记录。
func (s ExecutionStore) RecordUnknown(ctx context.Context, owner application.ExecutionOwner,
	nodeID, invocationID string,
) error {
	_, err := s.write(ctx, owner, uncertainInvocationSQL, nodeID, invocationID)
	return err
}

func (s ExecutionStore) RecordKnown(ctx context.Context, owner application.ExecutionOwner,
	nodeID, invocationID, outcome, evidence string,
) error {
	_, err := s.write(ctx, owner, knownInvocationSQL, nodeID, invocationID, outcome, evidence)
	return err
}

func (s ExecutionStore) FinishNode(ctx context.Context, owner application.ExecutionOwner,
	nodeID, state, resultRef string,
) error {
	_, err := s.write(ctx, owner, finishNodeSQL, nodeID, state, resultRef)
	return err
}

// write 独立取得运行行锁后再执行写语句，从新的 READ COMMITTED 快照核验租约和调用事实。
// 提交结果不明时只返回错误；不得据此认定未提交并自动重放出站调用。
func (s ExecutionStore) write(ctx context.Context, owner application.ExecutionOwner,
	query string, extra ...any,
) (string, error) {
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return "", err
	}
	defer Rollback(ctx, tx)
	const lock = `SELECT run_id::text FROM workflow_execution.workflow_run
WHERE tenant_id=$1 AND environment_ref=$2 AND run_id=$3 AND execution_epoch=$4 FOR UPDATE`
	args := []any{owner.TenantID, owner.EnvironmentRef, owner.RunID, owner.Epoch}
	var id string
	if err := tx.QueryRow(ctx, lock, args...).Scan(&id); err != nil {
		return "", executionWriteError(err)
	}
	args = append(append(args, owner.OwnerRef), extra...)
	if err := tx.QueryRow(ctx, query, args...).Scan(&id); err != nil {
		return "", executionWriteError(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return id, nil
}

// 不区分不存在和锁内护栏拒绝，以免泄露其他运行的存在性。
func executionWriteError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return application.ErrConflict
	}
	return err
}

// 所有写操作已持有运行行锁。用锁后的数据库时钟判断实际租约，
// 租约失效、截止、状态改变或已切换持有者时，所有下游数据修改 CTE 都没有输入。
const activeExecutionSQL = `
WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS checked_at),
active AS MATERIALIZED (
    SELECT r.*, t.checked_at FROM workflow_execution.workflow_run r CROSS JOIN tick t
    WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3 AND r.execution_epoch=$4
      AND r.lease_owner_ref=$5 AND r.state='RUNNING' AND r.lease_until>t.checked_at AND r.deadline_at>t.checked_at
), `

// 节点以运行内精确坐标隔离。W1 总是根图路径、首次尝试，重复开始原地拒绝。
const openNodeSQL = activeExecutionSQL + `
node_changed AS (
    INSERT INTO workflow_execution.node_execution (
        node_execution_id, tenant_id, environment_ref, run_id, node_id, attempt_no,
        execution_epoch, state, created_at, updated_at
    )
    SELECT $6, tenant_id, environment_ref, run_id, $7, 1, execution_epoch, $8, checked_at, checked_at FROM active
    ON CONFLICT ON CONSTRAINT uk_node_execution_attempt DO NOTHING
    RETURNING *
)` + singleNodeEventSQL

// 取活动节点时同时比对运行坐标和纪元，不能凭节点 UUID 访问另一个运行。
const activeNodeSQL = activeExecutionSQL + `
node_ready AS MATERIALIZED (
    SELECT n.*, a.lease_owner_ref, a.checked_at
    FROM workflow_execution.node_execution n JOIN active a USING (tenant_id, environment_ref, run_id, execution_epoch)
    WHERE n.node_execution_id=$6 AND n.state='RUNNING'
), `

// 单动作 W1 不允许相同节点的第二份调用意图。所有意图写均遵守同一个父运行行锁，
// 因而即便两笔请求使用不同调用 ID，其中一笔也必然看见对方已提交的意图。
const intentSQL = activeNodeSQL + `
inserted AS (
    INSERT INTO workflow_execution.node_invocation (
        invocation_id, authorization_ref, tenant_id, environment_ref, run_id, node_execution_id,
        execution_epoch, execution_subject_ref, resource_version_ref, action, tool_ref, request_digest,
        idempotency_key, state, created_at, updated_at
    )
    SELECT $7,$8,n.tenant_id,n.environment_ref,n.run_id,n.node_execution_id,n.execution_epoch,
        n.lease_owner_ref,$9,$10,NULLIF($11::text,''),$12,$13,'INTENT',n.checked_at,n.checked_at
    FROM node_ready n
    WHERE NOT EXISTS (
        SELECT 1 FROM workflow_execution.node_invocation i
        WHERE i.tenant_id=n.tenant_id AND i.environment_ref=n.environment_ref
          AND i.run_id=n.run_id AND i.node_execution_id=n.node_execution_id
    )
    ON CONFLICT DO NOTHING RETURNING invocation_id
)
SELECT invocation_id FROM inserted`

// 绑定实际发送持有者和原调用标识；只允许 INTENT 单向推进一次。
const dispatchInvocationSQL = activeNodeSQL + `
changed AS (
    UPDATE workflow_execution.node_invocation i
    SET state='DISPATCHED', updated_at=greatest(i.updated_at,n.checked_at)
    FROM node_ready n
    WHERE i.node_execution_id=n.node_execution_id AND i.invocation_id=$7
      AND i.execution_subject_ref=n.lease_owner_ref AND i.execution_epoch=n.execution_epoch AND i.state='INTENT'
    RETURNING i.invocation_id
)
SELECT invocation_id FROM changed`

// 如果调用已知完成或确认未发送，只保存其证据引用；不扩大此证据的访问权限。
const knownInvocationSQL = activeNodeSQL + `
changed AS (
    UPDATE workflow_execution.node_invocation i
    SET state=$8, evidence_ref=$9, updated_at=greatest(i.updated_at,n.checked_at)
    FROM node_ready n
    WHERE i.node_execution_id=n.node_execution_id AND i.invocation_id=$7
      AND i.execution_subject_ref=n.lease_owner_ref AND i.execution_epoch=n.execution_epoch AND i.state='DISPATCHED'
    RETURNING i.invocation_id
)
SELECT invocation_id FROM changed`

// 节点只能在无待处理调用、或已有与节点结论相符的权威调用回执时完成。
const finishNodeSQL = activeNodeSQL + `
node_changed AS (
    UPDATE workflow_execution.node_execution row
    SET state=$7, result_ref=NULLIF($8::text,''), updated_at=greatest(row.updated_at,n.checked_at)
    FROM node_ready n
    WHERE row.node_execution_id=n.node_execution_id AND NOT EXISTS (
        SELECT 1 FROM workflow_execution.node_invocation i
        WHERE i.node_execution_id=n.node_execution_id AND
            (i.state NOT IN ('CONFIRMED','NOT_SENT') OR (i.state='NOT_SENT' AND $7='SUCCEEDED'))
    )
    RETURNING row.*
)` + singleNodeEventSQL

// 节点变化及对应事件与运行水位一同提交。无节点写入就不会空增水位。
const singleNodeEventSQL = `
, marked AS (
    UPDATE workflow_execution.workflow_run r
    SET event_seq=r.event_seq+1, updated_at=greatest(r.updated_at,a.checked_at)
    FROM active a JOIN node_changed n USING (tenant_id,environment_ref,run_id,execution_epoch)
    WHERE r.run_id=a.run_id
    RETURNING r.event_seq, a.checked_at, n.*
), written AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id, environment_ref, run_id, event_seq, execution_epoch, node_execution_id, kind, state, occurred_at
    )
    SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,node_execution_id,'NODE_STATE',state,checked_at
    FROM marked RETURNING node_execution_id
)
SELECT node_execution_id::text FROM written`

// 发送后结果未知，必须原子冻结调用、节点及运行。节点事件在运行事件之前；
// 保留原 invocation_id 与纪元作为后续查证依据，不伪造已确认回执。
const uncertainInvocationSQL = activeNodeSQL + `
inv_changed AS (
    UPDATE workflow_execution.node_invocation i
    SET state='RECOVERY_REQUIRED', updated_at=greatest(i.updated_at,n.checked_at)
    FROM node_ready n
    WHERE i.node_execution_id=n.node_execution_id AND i.invocation_id=$7
      AND i.execution_subject_ref=n.lease_owner_ref AND i.execution_epoch=n.execution_epoch AND i.state='DISPATCHED'
    RETURNING i.node_execution_id, i.invocation_id, n.checked_at
), node_changed AS (
    UPDATE workflow_execution.node_execution n
    SET state='RECOVERY_REQUIRED', updated_at=greatest(n.updated_at,i.checked_at)
    FROM inv_changed i WHERE n.node_execution_id=i.node_execution_id
    RETURNING n.*, i.invocation_id, i.checked_at
), run_changed AS (
    UPDATE workflow_execution.workflow_run r
    SET state='RECOVERY_REQUIRED', lease_owner_ref=NULL, lease_until=NULL, event_seq=r.event_seq+2,
        updated_at=greatest(r.updated_at,n.checked_at)
    FROM node_changed n WHERE r.run_id=n.run_id
    RETURNING n.*, r.event_seq
), written AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id, environment_ref, run_id, event_seq, execution_epoch, node_execution_id, kind, state, occurred_at
    )
    SELECT tenant_id,environment_ref,run_id,event_seq-1,execution_epoch,node_execution_id,
        'NODE_STATE','RECOVERY_REQUIRED',checked_at FROM run_changed
    UNION ALL
    SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,NULL,
        'RUN_STATE','RECOVERY_REQUIRED',checked_at FROM run_changed
    RETURNING event_seq, run_id
)
SELECT r.invocation_id FROM run_changed r JOIN written w ON r.run_id=w.run_id AND r.event_seq=w.event_seq`
