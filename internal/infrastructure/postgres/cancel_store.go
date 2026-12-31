package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"dashu-ai/workflow-engine/internal/application"
)

// CancelStore 只接受应用层已验权的命令，不持有网络授权或执行依赖。
type CancelStore struct{ DB TransactionStarter }

// AcceptCancel 在 READ COMMITTED 下提交已验权的取消命令。
// 该隔离级别让并发同键 INSERT 等待赢家提交后，紧随其后的回执读取能看到完整结果。
func (c CancelStore) AcceptCancel(ctx context.Context, command application.CommandKey, req application.CancelRequest,
) (application.CommandReceipt, error) {
	tx, err := c.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return application.CommandReceipt{}, err
	}
	defer Rollback(ctx, tx)
	return acceptCancel(ctx, tx, req, command)
}

// acceptCancel 锁前查原键，锁后再次读取等待期间可能提交的原回执。
// 同键异参拒绝；只有新键检查当前纪元，跨运行的同键竞争由唯一约束处理。
func acceptCancel(ctx context.Context, tx pgx.Tx, req application.CancelRequest, command application.CommandKey,
) (application.CommandReceipt, error) {
	r := req.Run
	args := []any{r.TenantID, r.EnvironmentRef, command.Caller, command.Key}
	digest := command.Digest
	if receipt, err := readCancelReceipt(ctx, tx, digest, args); !errors.Is(err, pgx.ErrNoRows) {
		return receipt, err
	}
	epoch, state, err := LockCommandRun(ctx, tx, r)
	if err != nil {
		return application.CommandReceipt{}, err
	}
	if receipt, err := readCancelReceipt(ctx, tx, digest, args); !errors.Is(err, pgx.ErrNoRows) {
		return receipt, err
	}
	if epoch != r.Epoch {
		return application.CommandReceipt{}, application.ErrConflict
	}
	return writeCancel(ctx, tx, req, state, args, digest)
}

// readCancelReceipt 复用通用回执读取，只比较已绑定摘要，不按当前状态重新推导取消结果。
func readCancelReceipt(ctx context.Context, tx pgx.Tx, digest string, args []any) (application.CommandReceipt, error) {
	return ReadCommandReceipt(ctx, tx, lookupCancelReceiptSQL, digest, args)
}

// LockCommandRun 先锁父运行；后续语句必须重新核对调用和成果意图，不能用锁等待前的快照。
func LockCommandRun(ctx context.Context, tx pgx.Tx, r application.RunCoordinate) (int64, application.State, error) {
	var epoch int64
	var state application.State
	err := tx.QueryRow(ctx, lockCommandRunSQL, r.TenantID, r.EnvironmentRef, r.RunID).Scan(&epoch, &state)
	return epoch, state, WriteError(err)
}

// ReadCommandReceipt 只比较已绑定的摘要，不根据当前业务状态重新推导原回执。
// 保留缺行和查询错误的区别，恢复端口只有确无回执时才触发证据查询。
func ReadCommandReceipt(ctx context.Context, db RowQuerier, query, digest string, args []any,
) (application.CommandReceipt, error) {
	var stored string
	var receipt application.CommandReceipt
	err := db.QueryRow(ctx, query, args...).Scan(
		&receipt.OperationID, &receipt.RunID, &receipt.Kind, &receipt.Status, &receipt.HTTPStatus, &stored)
	if err != nil {
		return application.CommandReceipt{}, err
	}
	if stored != digest {
		return application.CommandReceipt{}, application.ErrIdempotency
	}
	return receipt, nil
}

// WriteError 将守卫 SQL 未匹配映射为冲突；数据库本身的故障则原样上报。
func WriteError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return application.ErrConflict
	}
	return err
}

// writeCancel 先占用命令键，再写运行和事件；提交失败时不交付回执。
// 同纪元已经取消或正在取消的新键只记 NOOP，不重复生成状态事件。
func writeCancel(ctx context.Context, tx pgx.Tx, req application.CancelRequest, state application.State,
	args []any, digest string,
) (application.CommandReceipt, error) {
	r := req.Run
	receipt := application.CommandReceipt{RunID: r.RunID, Kind: "CANCEL", Status: "ACCEPTED", HTTPStatus: 202}
	switch state {
	case application.Queued, application.Running, application.Waiting:
	case application.Cancelling, application.Cancelled:
		receipt.Status, receipt.HTTPStatus = "NOOP", 200
	default:
		return application.CommandReceipt{}, application.ErrConflict
	}
	op, err := application.NewID()
	if err != nil {
		return application.CommandReceipt{}, err
	}
	params := append(args, op, r.RunID, digest, req.DecisionRef, receipt.Status, receipt.HTTPStatus)
	err = tx.QueryRow(ctx, insertCancelReceiptSQL, params...).Scan(&receipt.OperationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return readCancelReceipt(ctx, tx, digest, args)
	}
	if err != nil {
		return application.CommandReceipt{}, err
	}
	if receipt.Status == "ACCEPTED" {
		var id string
		err := tx.QueryRow(ctx, advanceCancellationSQL, r.TenantID, r.EnvironmentRef, r.RunID, r.Epoch,
			req.DecisionRef).Scan(&id)
		if err != nil {
			return application.CommandReceipt{}, WriteError(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return application.CommandReceipt{}, err
	}
	return receipt, nil
}

const lockCommandRunSQL = `SELECT execution_epoch,state FROM workflow_execution.workflow_run
WHERE tenant_id=$1 AND environment_ref=$2 AND run_id=$3 FOR UPDATE`

const lookupCancelReceiptSQL = `SELECT operation_id::text,run_id::text,kind,status,http_status,request_digest::text
FROM workflow_execution.run_operation
WHERE tenant_id=$1 AND environment_ref=$2 AND caller_ref=$3 AND idempotency_key=$4 AND kind='CANCEL'`

// 幂等作用域与数据库唯一键一致，调用方、命令种类和环境互不污染。
const insertCancelReceiptSQL = `INSERT INTO workflow_execution.run_operation (
    tenant_id,environment_ref,caller_ref,idempotency_key,operation_id,run_id,request_digest,
    decision_ref,status,http_status,kind
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'CANCEL')
ON CONFLICT ON CONSTRAINT uk_run_operation_key DO NOTHING RETURNING operation_id::text`

// 仅对没有成果意图、没有外部调用且没有历史未结节点的根图收口。
// 检测到外部调用即保守走待核对路径：当前切片尚未接入权威回执解释。
// 已领取且存在未知事实时保留租约供过期收口，但 CANCELLING 已阻断常规写与续租。
const advanceCancellationSQL = `
WITH candidate AS MATERIALIZED (
    SELECT r.*,clock_timestamp() AS checked_at,
        r.result_write_started OR EXISTS (
            SELECT 1 FROM workflow_execution.node_invocation i
            WHERE i.tenant_id=r.tenant_id AND i.environment_ref=r.environment_ref AND i.run_id=r.run_id
        ) OR EXISTS (
            SELECT 1 FROM workflow_execution.node_execution n
            WHERE n.tenant_id=r.tenant_id AND n.environment_ref=r.environment_ref AND n.run_id=r.run_id
              AND (n.state='RECOVERY_REQUIRED' OR (n.execution_epoch<>r.execution_epoch
                   AND n.state IN ('PENDING','RUNNING','WAITING')))
        ) AS needs_reconciliation
    FROM workflow_execution.workflow_run r
    WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3 AND r.execution_epoch=$4
      AND r.state IN ('QUEUED','RUNNING','WAITING')
), nodes_closed AS (
    UPDATE workflow_execution.node_execution n
    SET state='CANCELLED',updated_at=greatest(n.updated_at,c.checked_at)
    FROM candidate c
    WHERE NOT c.needs_reconciliation AND n.tenant_id=c.tenant_id AND n.environment_ref=c.environment_ref
      AND n.run_id=c.run_id AND n.execution_epoch=c.execution_epoch AND n.state IN ('PENDING','RUNNING','WAITING')
    RETURNING n.node_execution_id
), final_state AS (
    SELECT c.*, CASE WHEN NOT c.needs_reconciliation THEN 'CANCELLED'
                     WHEN c.lease_until IS NULL THEN 'RECOVERY_REQUIRED' ELSE 'CANCELLING' END AS target
    FROM candidate c
), run_changed AS (
    UPDATE workflow_execution.workflow_run r
    SET state=f.target, updated_at=greatest(r.updated_at,f.checked_at),
        lease_until=CASE WHEN f.target='CANCELLING' THEN r.lease_until END,
        lease_owner_ref=CASE WHEN f.target='CANCELLING' THEN r.lease_owner_ref END,
        event_seq=r.event_seq+1+(SELECT count(*) FROM nodes_closed)+CASE WHEN f.target='CANCELLING' THEN 0 ELSE 1 END
    FROM final_state f WHERE r.run_id=f.run_id
    RETURNING r.*,f.event_seq AS previous_seq,f.checked_at
), events AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id,environment_ref,run_id,event_seq,execution_epoch,node_execution_id,kind,state,evidence_ref,occurred_at
    )
    SELECT tenant_id,environment_ref,run_id,previous_seq+1,execution_epoch,NULL::uuid,
           'RUN_STATE','CANCELLING',$5::text,checked_at FROM run_changed
    UNION ALL
    SELECT r.tenant_id,r.environment_ref,r.run_id,r.previous_seq+1+row_number() OVER (ORDER BY n.node_execution_id),
           r.execution_epoch,n.node_execution_id,'NODE_STATE','CANCELLED',NULL,r.checked_at
    FROM run_changed r CROSS JOIN nodes_closed n
    UNION ALL
    SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,NULL::uuid,
           'RUN_STATE',state,NULL,checked_at FROM run_changed WHERE state<>'CANCELLING'
    RETURNING run_id,event_seq
)
SELECT r.run_id::text FROM run_changed r JOIN events e ON e.run_id=r.run_id AND e.event_seq=r.event_seq`
