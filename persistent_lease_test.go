package workflowengine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPersistentLeasesPostgres(t *testing.T) {
	dsn := os.Getenv("DASHU_WORKFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("仅在已经迁移的临时 PostgreSQL 库运行")
	}
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
	defer stop()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	for _, tc := range []struct {
		name string
		run  func(*testing.T, context.Context, *pgxpool.Pool, *PersistentLeases, RunCoordinate)
	}{
		{"并发排他领取与租约过期待核对", testLeaseLifecycle},
		{"初始事件写失败回滚状态和租约", testLeaseEventRollback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leases, err := NewPersistentLeases(pool)
			if err != nil {
				t.Fatal(err)
			}
			run := seedLeaseRun(t, ctx, pool)
			tc.run(t, ctx, pool, leases, run)
		})
	}
}

func seedLeaseRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool) RunCoordinate {
	t.Helper()
	d := makePersistentRequest(t)
	s, err := NewPersistentStarter(pool, guard{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Start(ctx, "governance", "first-start", d)
	if err != nil {
		t.Fatal(err)
	}
	return RunCoordinate{TenantID: d.TenantID, EnvironmentRef: d.EnvironmentRef, RunID: r.RunID, Epoch: 1}
}

func testLeaseLifecycle(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, leases *PersistentLeases, run RunCoordinate,
) {
	owner := acquireTogether(t, ctx, leases, run)
	for _, tc := range []struct {
		name, owner  string
		epoch        int64
		modifyTenant bool
	}{
		{"非持有者", "other", 1, false},
		{"错误纪元", owner, 2, false},
		{"不同租户", owner, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := run
			target.Epoch = tc.epoch
			if tc.modifyTenant {
				target.TenantID += "-other"
			}
			if _, err := leases.Renew(ctx, target, tc.owner, 20*time.Second); !errors.Is(err, ErrConflict) {
				t.Fatalf("错误绑定未被拒绝: %v", err)
			}
		})
	}
	if r, err := leases.Renew(ctx, run, owner, 20*time.Second); err != nil || r.EventSeq != 2 {
		t.Fatalf("续租应保留水位: %+v %v", r, err)
	}
	if _, err := leases.Expire(ctx, run); !errors.Is(err, ErrConflict) {
		t.Fatalf("未到期租约不应过期: %v", err)
	}
	forceExpiry(t, ctx, pool, run)
	if _, err := leases.Renew(ctx, run, owner, 20*time.Second); !errors.Is(err, ErrConflict) {
		t.Fatalf("已过期租约不能续期: %v", err)
	}
	view, err := leases.Expire(ctx, run)
	if err != nil || view.State != RecoveryRequired || view.EventSeq != 3 ||
		view.Epoch != 1 || view.OwnerRef != "" || view.LeaseUntil != nil {
		t.Fatalf("应进入原纪元待核对: %+v %v", view, err)
	}
	if _, err := leases.Acquire(ctx, run, "new-owner", time.Second); !errors.Is(err, ErrConflict) {
		t.Fatalf("待核对不能再次直接领取: %v", err)
	}
	verifyLeaseRows(t, ctx, pool, run, RecoveryRequired, 3)
}

func acquireTogether(t *testing.T, ctx context.Context, leases *PersistentLeases, run RunCoordinate) string {
	t.Helper()
	type result struct {
		v   LeaseView
		err error
	}
	const competitors = 8
	start, results := make(chan struct{}), make(chan result, competitors)
	for i := range competitors {
		go func() {
			<-start
			v, err := leases.Acquire(ctx, run, fmt.Sprintf("owner-%d", i), 20*time.Second)
			results <- result{v, err}
		}()
	}
	close(start)
	var owner string
	for range competitors {
		r := <-results
		if errors.Is(r.err, ErrConflict) {
			continue
		}
		if r.err != nil || owner != "" || r.v.OwnerRef == "" || r.v.LeaseUntil == nil || r.v.EventSeq != 2 {
			t.Fatalf("只能产生一个可用租约: %+v %v", r.v, r.err)
		}
		owner = r.v.OwnerRef
	}
	if owner == "" {
		t.Fatal("没有领取成功的执行者")
	}
	return owner
}

func forceExpiry(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate) {
	t.Helper()
	const query = `UPDATE workflow_execution.workflow_run SET lease_until = clock_timestamp() - interval '1 second'
WHERE tenant_id = $1 AND environment_ref = $2 AND run_id = $3`
	if _, err := pool.Exec(ctx, query, run.TenantID, run.EnvironmentRef, run.RunID); err != nil {
		t.Fatal(err)
	}
}

func testLeaseEventRollback(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, leases *PersistentLeases, run RunCoordinate,
) {
	// 仅在隔离库制作序号碰撞，强制下一次领取的事件写入违反主键。
	const conflict = `INSERT INTO workflow_execution.run_event (
    tenant_id, environment_ref, run_id, event_seq, execution_epoch, kind, state, occurred_at
) VALUES ($1,$2,$3,2,1,'RUN_STATE','QUEUED',now())`
	if _, err := pool.Exec(ctx, conflict, run.TenantID, run.EnvironmentRef, run.RunID); err != nil {
		t.Fatal(err)
	}
	if _, err := leases.Acquire(ctx, run, "owner", time.Second); err == nil || errors.Is(err, ErrConflict) {
		t.Fatalf("事件写失败必须作为数据库错误返回: %v", err)
	}
	const remove = `DELETE FROM workflow_execution.run_event
WHERE tenant_id = $1 AND environment_ref = $2 AND run_id = $3 AND event_seq = 2`
	if _, err := pool.Exec(ctx, remove, run.TenantID, run.EnvironmentRef, run.RunID); err != nil {
		t.Fatal(err)
	}
	verifyLeaseRows(t, ctx, pool, run, Queued, 1)
	if view, err := leases.Acquire(ctx, run, "new-owner", time.Second); err != nil || view.OwnerRef != "new-owner" {
		t.Fatalf("不应残留失败事务的租约: %+v %v", view, err)
	}
}

func verifyLeaseRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, state State, seq int64) {
	t.Helper()
	const query = `SELECT r.state,r.event_seq,
    (SELECT count(*) FROM workflow_execution.run_event e
     WHERE e.tenant_id = r.tenant_id AND e.environment_ref = r.environment_ref AND e.run_id = r.run_id)
FROM workflow_execution.workflow_run r WHERE r.tenant_id = $1 AND r.environment_ref = $2 AND r.run_id = $3`
	var actual string
	var watermark, events int64
	err := pool.QueryRow(ctx, query, run.TenantID, run.EnvironmentRef, run.RunID).Scan(&actual, &watermark, &events)
	if err != nil || actual != string(state) || watermark != seq || events != seq {
		t.Fatalf("运行=%s 水位=%d 事件=%d；%v", actual, watermark, events, err)
	}
}
