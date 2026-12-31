package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"dashu-ai/workflow-engine/internal/application"
)

// QueryDatabase 是运行主库的只读投影入口；事件回放需要同事务的边界和分页结果。
type QueryDatabase interface {
	RowQuerier
	Query(context.Context, string, ...any) (pgx.Rows, error)
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

// RunReader 查询指定作用域的运行、节点、事件和对外可见回执，不决定调用方业务权限。
type RunReader struct{ DB QueryDatabase }

var _ application.RunQueryStore = RunReader{}

func (r RunReader) ReadRun(
	ctx context.Context, scope application.QueryScope, id string,
) (application.RunProjection, error) {
	var v application.RunProjection
	row := r.DB.QueryRow(ctx, httpRunSQL, scope.TenantID, scope.EnvironmentRef, id)
	err := row.Scan(&v.RunID, &v.TaskID, &v.AttemptID, &v.WorkflowID, &v.VersionID, &v.DefinitionDigest,
		&v.ManifestDigest, &v.Purpose, &v.State, &v.Epoch, &v.CreatedAt, &v.UpdatedAt, &v.DeadlineAt,
		&v.ResultRef, &v.FailureCode, &v.CheckpointID, &v.Watermark)
	return v, queryError(err)
}

// ReadOperation 不提供内部成果对账回执，防止扩大原九项 HTTP 契约的可见范围。
func (r RunReader) ReadOperation(
	ctx context.Context, scope application.QueryScope, id string,
) (application.CommandReceipt, error) {
	op := application.CommandReceipt{OperationID: id}
	row := r.DB.QueryRow(ctx, httpOperationSQL, scope.TenantID, scope.EnvironmentRef, id)
	err := row.Scan(&op.RunID, &op.Kind, &op.Status)
	return op, queryError(err)
}

// ReadEvents 在一个只读快照里复核事件保留范围，避免边界与分页结果跨事务漂移。
func (r RunReader) ReadEvents(
	ctx context.Context, scope application.QueryScope, id string, pos application.QueryPosition, count int,
) ([]application.EventProjection, error) {
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	tx, err := r.DB.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	defer closeReadSnapshot(ctx, tx)
	var tail, earliest int64
	row := tx.QueryRow(ctx, httpEventBoundsSQL, scope.TenantID, scope.EnvironmentRef, id)
	if err := row.Scan(&tail, &earliest); err != nil {
		return nil, queryError(err)
	}
	after := pos.Sequence
	if pos.Present && (after > tail || earliest > 0 && after < earliest-1 || earliest == 0 && after < tail) {
		return nil, application.ErrConflict
	}
	rows, err := tx.Query(ctx, httpEventsSQL, scope.TenantID, scope.EnvironmentRef, id, after, count)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEvents(rows, count)
}

func scanEvents(rows pgx.Rows, count int) ([]application.EventProjection, error) {
	items := make([]application.EventProjection, 0, count)
	for rows.Next() {
		var v application.EventProjection
		if err := rows.Scan(&v.Sequence, &v.Kind, &v.OccurredAt, &v.Epoch, &v.NodeExecutionID, &v.State,
			&v.FailureCode, &v.EvidenceRef); err != nil {
			return nil, err
		}
		items = append(items, v)
	}
	return items, rows.Err()
}

// ReadNodes 按创建时刻、UUID 进行键集分页，权限裁剪不在 SQL 中改变分页范围。
func (r RunReader) ReadNodes(ctx context.Context, scope application.QueryScope, run, filter string,
	pos application.QueryPosition, count int,
) ([]application.NodeProjection, error) {
	var id *string
	if pos.ID != "" {
		id = &pos.ID
	}
	rows, err := r.DB.Query(ctx, httpNodesSQL, scope.TenantID, scope.EnvironmentRef, run, filter,
		pos.Created, id, count)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]application.NodeProjection, 0, count)
	for rows.Next() {
		var v application.NodeProjection
		err := rows.Scan(&v.ID, &v.NodeID, &v.Attempt, &v.IterationPath, &v.State, &v.UpdatedAt,
			&v.ResultRef, &v.FailureCode, &v.CreatedAt)
		if err != nil {
			return nil, err
		}
		items = append(items, v)
	}
	return items, rows.Err()
}

// CheckSchema 验证迁移列和最小读权限，不扫描业务数据或探测外部依赖。
func (r RunReader) CheckSchema(ctx context.Context) error {
	var count int64
	return r.DB.QueryRow(ctx, httpSchemaSQL).Scan(&count)
}

func queryError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return application.ErrNotFound
	}
	return err
}

// closeReadSnapshot 在请求取消后仍及时释放只读事务，不用清理错误替换原查询结果。
func closeReadSnapshot(ctx context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}
