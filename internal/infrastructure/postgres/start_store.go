package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"kaiwu-ai/workflow-engine/internal/application"
)

// TransactionStarter 是写适配器需要的最小事务依赖，不附带迁移或连接管理能力。
type TransactionStarter interface {
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

// StartStore 只负责提交已验权命令，不是可直接接收请求的业务入口。
type StartStore struct{ DB TransactionStarter }

// AcceptStart 由应用层验权后调用，事务内先查原键再决定是否创建运行。
// 参数、回执与首事件同事务提交；任何提交失败都不向调用方交付运行引用，
// 以免数据库已提交而客户端把未知结果当成受理失败后重发。
func (s StartStore) AcceptStart(ctx context.Context, command application.CommandKey, d application.Dispatch,
) (application.StartReceipt, error) {
	// READ COMMITTED 使冲突 INSERT 等待赢家后，下一条 SELECT 能读到其完整回执。
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return application.StartReceipt{}, err
	}
	defer Rollback(ctx, tx)
	return acceptStart(ctx, tx, command.Caller, command.Key, d, command.Digest)
}

// Rollback 使用独立的有界上下文，即便原请求已取消仍释放事务和锁。
func Rollback(ctx context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}

// acceptStart 先查原键，只有确无回执才尝试创建运行。
// 提交失败不交付运行引用，即便数据库可能已提交；调用方须按原键查证。
func acceptStart(ctx context.Context, tx pgx.Tx, caller, key string, d application.Dispatch, digest string,
) (application.StartReceipt, error) {
	original, err := lookupReceipt(ctx, tx, d, caller, key, digest)
	if !errors.Is(err, pgx.ErrNoRows) {
		return original, err
	}
	runID, fresh, err := ensureStartRun(ctx, tx, d, digest)
	if err != nil {
		return application.StartReceipt{}, err
	}
	operationID, err := application.NewID()
	if err != nil {
		return application.StartReceipt{}, err
	}
	changed, err := insertStartReceipt(ctx, tx, d, caller, key, digest, runID, operationID)
	if err != nil {
		return application.StartReceipt{}, err
	}
	if !changed {
		// 并发赢家先占键；读其原回执，由外层回滚本次可能先写入的运行。
		return lookupReceipt(ctx, tx, d, caller, key, digest)
	}
	if fresh {
		if err := insertFirstEvent(ctx, tx, d, runID); err != nil {
			return application.StartReceipt{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return application.StartReceipt{}, err
	}
	return application.StartReceipt{OperationID: operationID, RunID: runID, Kind: "START", Status: "ACCEPTED"}, nil
}

// lookupReceipt 不按 run_id 或全局键查询；不同租户、环境和调用方的键独立。
// 只返回首次受理的数据，运行状态改变以后，同键重放仍返回原回执。
func lookupReceipt(ctx context.Context, tx pgx.Tx, d application.Dispatch, caller, key, want string,
) (application.StartReceipt, error) {
	const query = `
SELECT operation_id::text, run_id::text, kind, status, request_digest
FROM workflow_execution.run_operation
WHERE tenant_id = $1 AND environment_ref = $2 AND caller_ref = $3 AND kind = 'START' AND idempotency_key = $4`
	var r application.StartReceipt
	var digest string
	err := tx.QueryRow(ctx, query, d.TenantID, d.EnvironmentRef, caller, key).
		Scan(&r.OperationID, &r.RunID, &r.Kind, &r.Status, &digest)
	if err != nil {
		return application.StartReceipt{}, err
	}
	if digest != want {
		return application.StartReceipt{}, errors.Join(application.ErrIdempotency, application.ErrConflict)
	}
	return r, nil
}

// ensureStartRun 依赖派发尝试唯一约束，而非进程内锁；可由任意一台实例成为赢家。
// 如果尝试已存在，其经提交的 START 回执指纹是业务参数的第二层一致性证据。
func ensureStartRun(ctx context.Context, tx pgx.Tx, d application.Dispatch, digest string) (string, bool, error) {
	candidate, err := application.NewID()
	if err != nil {
		return "", false, err
	}
	const insert = `
INSERT INTO workflow_execution.workflow_run (
    run_id, tenant_id, environment_ref, task_id, attempt_id, workflow_id, version_id, definition_digest,
    manifest_digest, input_snapshot_ref, release_ref, budget_ref, purpose, deadline_at, event_seq
)
SELECT $1::uuid,$2,$3,$4,$5,$6,$7,$8,$9,$10, NULLIF($11::text,''), NULLIF($12::text,''),$13,$14,1
WHERE $14::timestamptz > now()
ON CONFLICT ON CONSTRAINT uk_workflow_run_attempt DO NOTHING
RETURNING run_id::text`
	var id string
	err = tx.QueryRow(ctx, insert, candidate, d.TenantID, d.EnvironmentRef, d.TaskID, d.AttemptID,
		d.Binding.WorkflowID, d.Binding.VersionID, d.Binding.DefinitionDigest, d.Binding.ManifestDigest,
		d.InputRef, d.ReleaseRef, d.BudgetRef, d.Purpose, d.Deadline).Scan(&id)
	if !errors.Is(err, pgx.ErrNoRows) {
		return id, err == nil, err
	}
	id, err = lookupAttempt(ctx, tx, d, digest)
	return id, false, err
}

// lookupAttempt 只认已提交回执，允许不同原键认领同一等价尝试。
func lookupAttempt(ctx context.Context, tx pgx.Tx, d application.Dispatch, want string) (string, error) {
	const query = `
SELECT r.run_id::text, o.request_digest
FROM workflow_execution.workflow_run r
JOIN workflow_execution.run_operation o USING (tenant_id, environment_ref, run_id)
WHERE r.tenant_id = $1 AND r.environment_ref = $2 AND r.task_id = $3 AND r.attempt_id = $4
  AND o.kind = 'START'
ORDER BY o.created_at, o.operation_id LIMIT 1`
	var id, digest string
	err := tx.QueryRow(ctx, query, d.TenantID, d.EnvironmentRef, d.TaskID, d.AttemptID).Scan(&id, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		// 正常情况下只有期限过滤使得写入和读回都没有记录。
		// 人工数据破坏或非完整迁移也应拒绝，不能根据缺行放行。
		return "", application.ErrPermission
	}
	if err != nil {
		return "", err
	}
	if digest != want {
		return "", application.ErrConflict
	}
	return id, nil
}

// insertStartReceipt 对调用方幂等键使用唯一约束。冲突仅意味着要读回，
// 不能据此认为参数相同，也不能让不同参数覆盖已经接受的原请求。
func insertStartReceipt(
	ctx context.Context, tx pgx.Tx, d application.Dispatch, caller, key, digest, runID, operationID string,
) (bool, error) {
	const query = `
INSERT INTO workflow_execution.run_operation (
    operation_id, tenant_id, environment_ref, run_id, caller_ref, kind, idempotency_key,
    request_digest, status, http_status
) VALUES ($1,$2,$3,$4,$5,'START',$6,$7,'ACCEPTED',202)
ON CONFLICT ON CONSTRAINT uk_run_operation_key DO NOTHING`
	result, err := tx.Exec(ctx, query, operationID, d.TenantID, d.EnvironmentRef, runID, caller, key, digest)
	return err == nil && result.RowsAffected() == 1, err
}

// insertFirstEvent 与新运行同事务提交，初始水位固定为一。
// 以后每个执行事件仍须在持有运行锁的状态事务中分配，不能沿用此初始化 SQL。
func insertFirstEvent(ctx context.Context, tx pgx.Tx, d application.Dispatch, runID string) error {
	const query = `
INSERT INTO workflow_execution.run_event (
    tenant_id, environment_ref, run_id, event_seq, execution_epoch, kind, state, occurred_at
) VALUES ($1,$2,$3,1,1,'RUN_STATE','QUEUED',now())`
	_, err := tx.Exec(ctx, query, d.TenantID, d.EnvironmentRef, runID)
	return err
}
