package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"dashu-ai/workflow-engine/internal/application"
)

// CommandDatabase 允许在锁外读原回执，写入则必须通过单独的主库事务。
type CommandDatabase interface {
	RowQuerier
	TransactionStarter
}

// ResultReconciliationStore 不持有治理或成果服务；只提交已查证的本地对账。
type ResultReconciliationStore struct{ DB CommandDatabase }

// FindResultReceipt 在锁外按原命令键查对账回执；只有确无回执才进入外部证据查证。
// 查询失败与缺行必须区分，避免把数据库不可用当作可以重新对账。
func (s ResultReconciliationStore) FindResultReceipt(
	ctx context.Context, key application.CommandKey, run application.RunCoordinate,
) (application.CommandReceipt, bool, error) {
	args := commandReceiptArgs(run, key)
	return classifyCommandLookup(ReadCommandReceipt(ctx, s.DB, lookupResultReceiptSQL, key.Digest, args))
}

// AcceptResultReconciliation 提交已查证的本地成果对账，不访问成果服务。
// 已查证事实必须与原运行、纪元和治理决定同事务落库；不明结果保持待核对。
func (s ResultReconciliationStore) AcceptResultReconciliation(
	ctx context.Context, key application.CommandKey, req application.ResultReconciliationRequest,
) (application.CommandReceipt, error) {
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return application.CommandReceipt{}, err
	}
	defer Rollback(ctx, tx)
	return acceptResultReconciliation(ctx, tx, req, commandReceiptArgs(req.Expected.Run, key), key.Digest)
}

// acceptResultReconciliation 与取消共用父行锁。取得锁后重新读取原回执和当前状态。
func acceptResultReconciliation(ctx context.Context, tx pgx.Tx, req application.ResultReconciliationRequest,
	args []any, digest string,
) (application.CommandReceipt, error) {
	r := req.Expected.Run
	epoch, state, err := LockCommandRun(ctx, tx, r)
	if err != nil {
		return application.CommandReceipt{}, err
	}
	receipt, err := ReadCommandReceipt(ctx, tx, lookupResultReceiptSQL, digest, args)
	if !errors.Is(err, pgx.ErrNoRows) {
		return receipt, err
	}
	if epoch != r.Epoch || state != application.RecoveryRequired {
		return application.CommandReceipt{}, application.ErrConflict
	}
	return writeResultReconciliation(ctx, tx, req, args, digest)
}

// writeResultReconciliation 先占用一次性治理决定及原命令键；终态写入失败则一并回滚占位。
// 没有对成果服务的写入，也不推进执行纪元。
func writeResultReconciliation(ctx context.Context, tx pgx.Tx, req application.ResultReconciliationRequest,
	args []any, digest string,
) (application.CommandReceipt, error) {
	p, r := req.Expected, req.Expected.Run
	id, err := application.NewID()
	if err != nil {
		return application.CommandReceipt{}, err
	}
	var op string
	params := append(args, id, r.RunID, digest, req.DecisionRef, p.ProofRef)
	err = tx.QueryRow(ctx, insertResultReceiptSQL, params...).Scan(&op)
	if errors.Is(err, pgx.ErrNoRows) {
		receipt, err := ReadCommandReceipt(ctx, tx, lookupResultReceiptSQL, digest, args)
		return receipt, WriteError(err)
	}
	if err != nil {
		return application.CommandReceipt{}, err
	}
	var runID string
	err = tx.QueryRow(ctx, finalizeResultSQL, r.TenantID, r.EnvironmentRef, r.RunID, r.Epoch,
		p.OutputDigest, p.ResultRef).Scan(&runID)
	if err != nil {
		return application.CommandReceipt{}, WriteError(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return application.CommandReceipt{}, err
	}
	return application.CommandReceipt{OperationID: op, RunID: runID,
		Kind: "RECONCILE_RESULT", Status: "ACCEPTED", HTTPStatus: 202}, nil
}

// 只有真正无回执时才能触发外部查证；摘要错配或存储故障不属于缺行。
func classifyCommandLookup(r application.CommandReceipt, err error) (application.CommandReceipt, bool, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return application.CommandReceipt{}, false, nil
	}
	return r, err == nil, err
}

// 原键始终绑定租户、环境和调用方，后续按命令种类进一步区分。
func commandReceiptArgs(r application.RunCoordinate, key application.CommandKey) []any {
	return []any{r.TenantID, r.EnvironmentRef, key.Caller, key.Key}
}

// 内部回执使用独立命令类型；不将外部证明携带到 HTTP 操作查询。
const lookupResultReceiptSQL = `SELECT operation_id::text,run_id::text,kind,status,http_status,request_digest
FROM workflow_execution.run_operation
WHERE tenant_id=$1 AND environment_ref=$2 AND caller_ref=$3 AND idempotency_key=$4 AND kind='RECONCILE_RESULT'`

// DO NOTHING 同时覆盖原键和一次性决定索引。冲突后在新快照只尝试读原键。
const insertResultReceiptSQL = `INSERT INTO workflow_execution.run_operation (
    tenant_id,environment_ref,caller_ref,idempotency_key,operation_id,run_id,request_digest,
    decision_ref,result_proof_ref,kind,status,http_status
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'RECONCILE_RESULT','ACCEPTED',202)
ON CONFLICT DO NOTHING RETURNING operation_id::text`

// 父行已持锁。摘要证明对应曾发送的本地根图成果；任何外部调用或已受理取消都排除。
// 本事务不改执行纪元、节点或检查点；两个事件与成果引用和原回执一起提交。
const finalizeResultSQL = `WITH timepoint AS MATERIALIZED (SELECT clock_timestamp() AS checked_at),
changed AS (
    UPDATE workflow_execution.workflow_run r
    SET state='SUCCEEDED', result_ref=$6, updated_at=greatest(r.updated_at,t.checked_at), event_seq=r.event_seq+2
    FROM timepoint t
    WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3 AND r.execution_epoch=$4
      AND r.state='RECOVERY_REQUIRED' AND r.lease_owner_ref IS NULL AND r.lease_until IS NULL
      AND r.failure_code IS NULL AND r.result_ref IS NULL AND r.result_write_started AND r.result_write_digest=$5
      AND EXISTS (
        SELECT 1 FROM workflow_execution.node_execution n
        WHERE (n.tenant_id,n.environment_ref,n.run_id)=(r.tenant_id,r.environment_ref,r.run_id)
          AND n.execution_epoch=r.execution_epoch AND n.state='SUCCEEDED'
      ) AND NOT EXISTS (
        SELECT 1 FROM workflow_execution.node_execution n
        WHERE (n.tenant_id,n.environment_ref,n.run_id)=(r.tenant_id,r.environment_ref,r.run_id)
          AND n.state NOT IN ('SUCCEEDED','SKIPPED')
      ) AND NOT EXISTS (
        SELECT 1 FROM workflow_execution.node_invocation i
        WHERE (i.tenant_id,i.environment_ref,i.run_id)=(r.tenant_id,r.environment_ref,r.run_id)
      ) AND NOT EXISTS (
        SELECT 1 FROM workflow_execution.run_operation o
        WHERE (o.tenant_id,o.environment_ref,o.run_id)=(r.tenant_id,r.environment_ref,r.run_id)
          AND o.kind='CANCEL' AND o.status='ACCEPTED'
      )
    RETURNING r.*,t.checked_at
), written AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,evidence_ref,occurred_at
    )
    SELECT tenant_id,environment_ref,run_id,event_seq-1,execution_epoch,'RESULT_AVAILABLE',NULL,result_ref,checked_at
    FROM changed
    UNION ALL
    SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,'RUN_STATE',state,NULL,checked_at FROM changed
    RETURNING run_id,event_seq
)
SELECT c.run_id::text FROM changed c JOIN written w ON w.run_id=c.run_id AND w.event_seq=c.event_seq`
