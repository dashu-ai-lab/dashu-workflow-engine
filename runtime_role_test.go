package workflowengine

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// 与管理员测试连接分开，真实使用无所有权的运行角色完成状态推进和回执读取。
func TestRuntimeRolePostgres(t *testing.T) {
	dsn := os.Getenv("DASHU_WORKFLOW_RUNTIME_TEST_DSN")
	if dsn == "" {
		t.Skip("需要隔离库专用运行角色连接")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	var privileged bool
	const roleCheck = `SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls
FROM pg_roles WHERE rolname=current_user`
	if err := pool.QueryRow(ctx, roleCheck).Scan(&privileged); err != nil || privileged {
		t.Fatalf("运行角色不允许拥有管理权限：%v", err)
	}
	run, f, objects, req := seedWaitingCheckpoint(t, ctx, pool)
	p := testCheckpoints(t, pool, objects)
	acceptResumeTest(t, ctx, testResumer(t, p), "role-resume", req)
	run.Epoch = 2
	s := testCheckpointScheduler(t, p, f, storeTestQueueResult, nil)
	claimResumeFromQueue(t, ctx, pool, run, f, s)
	verifyLeaseRows(t, ctx, pool, run, Succeeded, 17)
	verifySchedulerResult(t, ctx, pool, run, schedulerResultRef, 1, false)
	queued, _ := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":false}`)
	c := newTestCanceller(t, pool, nil)
	cancelReq := CancelRequest{Run: queued, DecisionRef: "cancel"}
	if _, err := c.Cancel(ctx, "governance", "role-cancel", cancelReq); err != nil {
		t.Fatal(err)
	}
	verifyLeaseRows(t, ctx, pool, queued, Cancelled, 3)
	// 复用真实九项路由测试的证明路径，覆盖调用意图的插入和阶段更新。
	t.Run("调用意图与在线证明", func(t *testing.T) { testHTTPProof(t, ctx, pool) })
	principal := WorkloadPrincipal{CallerRef: "governance",
		TenantID: run.TenantID, EnvironmentRef: run.EnvironmentRef}
	svc := testHTTPService(t, pool, principal, f, objects, nil)
	requireHTTP(t, handlerCaller(t, ctx, svc)("GET", "/readyz", "", "", nil), 200, 0)
	// WHERE false 只验证实际 SQL 权限，不触碰任何真实记录；每条独立执行，避免事务错误掩盖结果。
	for _, stmt := range []string{
		`UPDATE workflow_execution.workflow_run SET task_id='other' WHERE false`,
		`UPDATE workflow_execution.run_event SET state='FAILED' WHERE false`,
		`UPDATE workflow_execution.run_checkpoint SET engine_state_ref='other' WHERE false`,
		`UPDATE workflow_execution.run_operation SET status='NOOP' WHERE false`,
		`DELETE FROM workflow_execution.workflow_run WHERE false`,
		`DELETE FROM workflow_execution.run_event WHERE false`,
	} {
		t.Run(stmt, func(t *testing.T) {
			_, err := pool.Exec(ctx, stmt)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
				t.Fatalf("应由数据库拒绝越权操作：%v", err)
			}
		})
	}
	var canCreate, canTruncate bool
	const ddl = `SELECT has_schema_privilege(current_user,'workflow_execution','CREATE'),
    has_table_privilege(current_user,'workflow_execution.run_event','TRUNCATE')`
	if err := pool.QueryRow(ctx, ddl).Scan(&canCreate, &canTruncate); err != nil || canCreate || canTruncate {
		t.Fatalf("禁止 DDL 和清表：%v", err)
	}
}
