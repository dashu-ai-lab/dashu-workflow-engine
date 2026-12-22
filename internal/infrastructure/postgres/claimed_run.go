// Package postgres 将执行用例的持久操作适配到工作流运行主库。
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"kaiwu-ai/workflow-engine/internal/application"
)

// RowQuerier 只提供读回持久派发所需的能力；宿主必须传入领取租约的同一主库。
type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// ClaimedRunReader 不从内存或读副本恢复派发记录，也不读启动授权引用。
type ClaimedRunReader struct{ DB RowQuerier }

// LoadDispatch 的读回只是快照，后续持久变更仍须独立核验租约及截止。
func (r ClaimedRunReader) LoadDispatch(
	ctx context.Context, owner application.ExecutionOwner,
) (application.Dispatch, error) {
	const query = `SELECT tenant_id,environment_ref,task_id,attempt_id,input_snapshot_ref,
       coalesce(release_ref::text,''),coalesce(budget_ref::text,''),purpose,deadline_at,
       workflow_id::text,version_id::text,definition_digest,manifest_digest
FROM workflow_execution.workflow_run
WHERE tenant_id=$1 AND environment_ref=$2 AND run_id=$3 AND execution_epoch=$4 AND lease_owner_ref=$5
  AND state='RUNNING' AND lease_until>clock_timestamp() AND deadline_at>clock_timestamp()`
	var d application.Dispatch
	row := r.DB.QueryRow(ctx, query, owner.TenantID, owner.EnvironmentRef, owner.RunID, owner.Epoch, owner.OwnerRef)
	err := row.Scan(&d.TenantID, &d.EnvironmentRef, &d.TaskID, &d.AttemptID, &d.InputRef, &d.ReleaseRef,
		&d.BudgetRef, &d.Purpose, &d.Deadline, &d.Binding.WorkflowID, &d.Binding.VersionID,
		&d.Binding.DefinitionDigest, &d.Binding.ManifestDigest)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, application.ErrConflict
	}
	return d, err
}
