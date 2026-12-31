package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"dashu-ai/workflow-engine/internal/application"
)

// ResumeStore 只处理回执与恢复事务；检查点对象验证由应用用例在锁外调用。
type ResumeStore struct{ DB CommandDatabase }

// FindResumeReceipt 在锁外按原命令键查回执，并把「确无回执」与「查询失败」区分开。
// 只有确无回执才允许调用方进入证据查证，数据库故障不得被解释为可恢复。
func (p ResumeStore) FindResumeReceipt(
	ctx context.Context, key application.CommandKey, run application.RunCoordinate,
) (application.CommandReceipt, bool, error) {
	args := commandReceiptArgs(run, key)
	return classifyCommandLookup(ReadCommandReceipt(ctx, p.DB, lookupResumeReceiptSQL, key.Digest, args))
}

// AcceptResume 用 READ COMMITTED 事务提交一次性恢复决定。
// 检查点对象已在锁外验证，锁内只复核主库事实，避免把外部调用当作重跑机会。
func (p ResumeStore) AcceptResume(ctx context.Context, key application.CommandKey, req application.ResumeRequest,
	checked application.CheckedCheckpoint,
) (application.CommandReceipt, error) {
	tx, err := p.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return application.CommandReceipt{}, err
	}
	defer Rollback(ctx, tx)
	return acceptResume(ctx, tx, req, checked, commandReceiptArgs(req.Run, key), key.Digest)
}

// acceptResume 锁内仅复核主库事实，绝不访问治理或对象服务。
func acceptResume(ctx context.Context, tx pgx.Tx, req application.ResumeRequest, checked application.CheckedCheckpoint,
	args []any, digest string,
) (application.CommandReceipt, error) {
	r := req.Run
	epoch, state, err := LockCommandRun(ctx, tx, r)
	if err != nil {
		return application.CommandReceipt{}, err
	}
	receipt, err := ReadCommandReceipt(ctx, tx, lookupResumeReceiptSQL, digest, args)
	if !errors.Is(err, pgx.ErrNoRows) {
		return receipt, err
	}
	if epoch != r.Epoch || state != application.Waiting {
		return application.CommandReceipt{}, application.ErrConflict
	}
	current, err := ReadWaitingCheckpoint(ctx, tx, r, req.CheckpointID)
	if err != nil {
		return application.CommandReceipt{}, err
	}
	// 先比较截止时刻，再统一其时间表示，最后比较完整元数据。
	if !current.Deadline.Equal(checked.Deadline) {
		return application.CommandReceipt{}, application.ErrConflict
	}
	current.Deadline = checked.Deadline
	if current != checked {
		return application.CommandReceipt{}, application.ErrConflict
	}
	return writeResume(ctx, tx, req, args, digest)
}

// writeResume 只有获得原命令键和一次性治理决定，才将原检查点绑定到下一纪元。
func writeResume(ctx context.Context, tx pgx.Tx, req application.ResumeRequest, args []any, digest string,
) (application.CommandReceipt, error) {
	op, err := application.NewID()
	if err != nil {
		return application.CommandReceipt{}, err
	}
	r := req.Run
	var id string
	params := append(args, op, r.RunID, digest, req.DecisionRef)
	err = tx.QueryRow(ctx, insertResumeReceiptSQL, params...).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		receipt, err := ReadCommandReceipt(ctx, tx, lookupResumeReceiptSQL, digest, args)
		return receipt, WriteError(err)
	}
	if err != nil {
		return application.CommandReceipt{}, err
	}
	var newEpoch int64
	err = tx.QueryRow(ctx, advanceResumeSQL, r.TenantID, r.EnvironmentRef, r.RunID, r.Epoch,
		req.CheckpointID, req.DecisionRef).Scan(&newEpoch)
	if err != nil {
		return application.CommandReceipt{}, WriteError(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return application.CommandReceipt{}, err
	}
	return application.CommandReceipt{OperationID: id, RunID: r.RunID,
		Kind: "RESUME", Status: "ACCEPTED", HTTPStatus: 202}, nil
}

// ReadWaitingCheckpoint 只读当前等待且未过期运行的最新检查点。
func ReadWaitingCheckpoint(ctx context.Context, db RowQuerier, run application.RunCoordinate, id string,
) (application.CheckedCheckpoint, error) {
	return readCheckpointRecord(ctx, db, waitingCheckpointSQL, run, id)
}

// ReadClaimedCheckpoint 领取后按已提交的恢复指针及有效租约读原检查点，而非调用方自选 ID。
func ReadClaimedCheckpoint(ctx context.Context, db RowQuerier, run application.RunCoordinate, owner string,
) (application.CheckedCheckpoint, error) {
	return readCheckpointRecord(ctx, db, claimedCheckpointSQL, run, owner)
}

// readCheckpointRecord 统一检查点读回：扫描结果同时绑定运行、纪元和绑定摘要，
// 由 WriteError 把护栏未命中映射为冲突，调用方不能自行放宽坐标。
func readCheckpointRecord(ctx context.Context, db RowQuerier, query string, run application.RunCoordinate,
	idOrOwner string,
) (application.CheckedCheckpoint, error) {
	r := application.CheckedCheckpoint{Run: run}
	row := db.QueryRow(ctx, query, run.TenantID, run.EnvironmentRef, run.RunID, run.Epoch, idOrOwner)
	err := row.Scan(&r.ID, &r.Run.Epoch, &r.Sequence, &r.Binding.WorkflowID, &r.Binding.VersionID,
		&r.Binding.DefinitionDigest, &r.Binding.ManifestDigest, &r.InputRef,
		&r.Ref, &r.Digest, &r.Schema, &r.Deadline)
	return r, WriteError(err)
}

// 检查点 ID 必须属于同一运行与原纪元。恢复中的调度读取由已提交的指针和活动租约决定。
const checkpointRecordSQL = `SELECT c.checkpoint_id::text,c.execution_epoch,c.checkpoint_seq,
       r.workflow_id::text,r.version_id::text,c.definition_digest,r.manifest_digest,r.input_snapshot_ref,
       c.engine_state_ref,c.engine_state_digest,c.engine_schema_version,r.deadline_at
FROM workflow_execution.workflow_run r JOIN workflow_execution.run_checkpoint c
    ON c.tenant_id=r.tenant_id AND c.environment_ref=r.environment_ref AND c.run_id=r.run_id
WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3 AND r.execution_epoch=$4 AND `

const waitingCheckpointSQL = checkpointRecordSQL + `r.state='WAITING' AND r.lease_until IS NULL
  AND r.deadline_at>clock_timestamp() AND c.execution_epoch=r.execution_epoch AND c.checkpoint_id=$5
  AND NOT EXISTS (
      SELECT 1 FROM workflow_execution.run_checkpoint newer WHERE newer.tenant_id=c.tenant_id
      AND newer.environment_ref=c.environment_ref AND newer.run_id=c.run_id AND newer.checkpoint_seq>c.checkpoint_seq
  )`

const claimedCheckpointSQL = checkpointRecordSQL + `r.state='RUNNING' AND r.lease_owner_ref=$5
  AND r.lease_until>clock_timestamp() AND r.deadline_at>clock_timestamp()
  AND c.checkpoint_id=r.resume_checkpoint_id AND c.execution_epoch=r.execution_epoch-1`

const lookupResumeReceiptSQL = `SELECT operation_id::text,run_id::text,kind,status,http_status,request_digest::text
FROM workflow_execution.run_operation
WHERE tenant_id=$1 AND environment_ref=$2 AND caller_ref=$3 AND idempotency_key=$4 AND kind='RESUME'`

// 数据库唯一约束同时禁止重用原命令键和重复消费治理决定。
const insertResumeReceiptSQL = `INSERT INTO workflow_execution.run_operation (
    tenant_id,environment_ref,caller_ref,idempotency_key,operation_id,run_id,request_digest,
    decision_ref,kind,status,http_status
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'RESUME','ACCEPTED',202)
ON CONFLICT DO NOTHING RETURNING operation_id::text`

// 此路径只恢复安全 WAITING。不能把历史调用、成果意图或不明节点结果转换成重跑机会。
// 运行、检查点绑定、纪元、命令回执与新纪元事件在同一事务提交，不触发进程内执行。
const advanceResumeSQL = `
WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS checked_at), changed AS (
    UPDATE workflow_execution.workflow_run r
    SET state='QUEUED',resume_checkpoint_id=$5,execution_epoch=r.execution_epoch+1,
        event_seq=r.event_seq+1,updated_at=greatest(r.updated_at,t.checked_at)
    FROM tick t
    WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3 AND r.execution_epoch=$4
      AND r.state='WAITING' AND r.deadline_at>t.checked_at AND r.lease_until IS NULL
      AND r.result_ref IS NULL AND NOT r.result_write_started
      AND NOT EXISTS (
          SELECT 1 FROM workflow_execution.node_invocation i
          WHERE i.tenant_id=r.tenant_id AND i.environment_ref=r.environment_ref AND i.run_id=r.run_id
      ) AND NOT EXISTS (
          SELECT 1 FROM workflow_execution.node_execution n
          WHERE n.tenant_id=r.tenant_id AND n.environment_ref=r.environment_ref AND n.run_id=r.run_id
            AND n.state NOT IN ('SUCCEEDED','SKIPPED')
      )
    RETURNING r.*,t.checked_at
), events AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,evidence_ref,occurred_at
    )
    SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,'RUN_STATE',state,$6,checked_at FROM changed
    RETURNING run_id,event_seq
)
SELECT c.execution_epoch FROM changed c JOIN events e ON e.run_id=c.run_id AND e.event_seq=c.event_seq`
