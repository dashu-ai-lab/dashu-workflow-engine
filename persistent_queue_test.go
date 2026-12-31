package workflowengine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPersistentQueuePostgres(t *testing.T) {
	dsn := os.Getenv("DASHU_WORKFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("仅在已迁移的临时 PostgreSQL 库测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	for _, tc := range []struct {
		name string
		run  func(*testing.T, context.Context, *pgxpool.Pool)
	}{
		{"作用域与跳过锁定候选", testQueueScopeAndLock},
		{"持续续租与竞争者不重复执行", testQueueHeartbeat},
		{"续租失败取消执行上下文", testQueueRenewalLost},
		{"停止服务且过期只进入待核对", testQueueShutdown},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, ctx, pool) })
	}
}

func testQueueScopeAndLock(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	d := makePersistentRequest(t)
	first, f := seedSchedulerRequest(t, ctx, pool, d, branchGraph, `[]`, `{"use_left":true}`)
	d.AttemptID = "try-second"
	second, _ := seedSchedulerRequest(t, ctx, pool, d, branchGraph, `[]`, `{"use_left":true}`)
	d.EnvironmentRef = "different-environment"
	foreign, _ := seedSchedulerRequest(t, ctx, pool, d, branchGraph, `[]`, `{"use_left":true}`)
	d.EnvironmentRef, d.AttemptID = first.EnvironmentRef, "try-expired"
	expired, _ := seedSchedulerRequest(t, ctx, pool, d, branchGraph, `[]`, `{"use_left":true}`)
	const age = `UPDATE workflow_execution.workflow_run
SET created_at=clock_timestamp()-interval '1 minute', deadline_at=clock_timestamp()-interval '1 second'
WHERE run_id=$1`
	if _, err := pool.Exec(ctx, age, expired.RunID); err != nil {
		t.Fatal(err)
	}
	q := makeTestQueue(t, pool, first, f, "scope-worker", storeTestQueueResult)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	const lock = `SELECT run_id FROM workflow_execution.workflow_run WHERE run_id=$1 FOR UPDATE`
	if _, err := tx.Exec(ctx, lock, first.RunID); err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	assertQueueNext(t, short, q, second)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertQueueNext(t, ctx, q, first)
	assertQueueNext(t, ctx, q, RunCoordinate{})
	verifyLeaseRows(t, ctx, pool, first, Succeeded, 13)
	verifyLeaseRows(t, ctx, pool, second, Succeeded, 13)
	verifyLeaseRows(t, ctx, pool, foreign, Queued, 1)
	verifyLeaseRows(t, ctx, pool, expired, Queued, 1)
}

func testQueueHeartbeat(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":true}`)
	started := make(chan struct{})
	release := make(chan struct{})
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	writer := func(ctx context.Context, _ RunCoordinate, _ json.RawMessage) (string, error) {
		close(started)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-release:
			return schedulerResultRef, nil
		}
	}
	q := makeTestQueue(t, pool, run, f, "heartbeat-winner", writer)
	done := make(chan error, 1)
	go func() { _, err := q.RunNext(work); done <- err }()
	waitQueueStarted(t, work, started, done)
	initial := queueLeaseUntil(t, ctx, pool, run)
	other := makeTestQueue(t, pool, run, f, "heartbeat-loser", storeTestQueueResult)
	assertQueueNext(t, ctx, other, RunCoordinate{})
	// 观察真实数据库租约续期直到超过首次截止，避免把快速完成误作续租成功。
	awaitQueueRenewal(t, ctx, pool, run, initial, q.ttl)
	if got, err := other.ExpireNext(ctx); got.RunID != "" || err != nil {
		t.Fatalf("续租成功后不应进入待核对：%+v %v", got, err)
	}
	close(release)
	if err := receiveQueueResult(t, work, done); err != nil {
		t.Fatal(err)
	}
	verifyLeaseRows(t, ctx, pool, run, Succeeded, 13)
}

func testQueueRenewalLost(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":true}`)
	work, stop := context.WithTimeout(ctx, 4*time.Second)
	defer stop()
	started := make(chan struct{})
	writer := func(ctx context.Context, _ RunCoordinate, _ json.RawMessage) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	}
	q := makeTestQueue(t, pool, run, f, "lease-lost", writer)
	done := make(chan error, 1)
	go func() { _, err := q.RunNext(work); done <- err }()
	waitQueueStarted(t, work, started, done)
	forceExpiry(t, ctx, pool, run)
	err := receiveQueueResult(t, work, done)
	if work.Err() != nil || !errors.Is(err, ErrConflict) || !errors.Is(err, ErrUnknown) {
		t.Fatalf("应由续租失败取消运行并保留成果未知：%v", err)
	}
	verifyLeaseRows(t, ctx, pool, run, Running, 11)
	assertQueueNext(t, ctx, q, RunCoordinate{})
}

func testQueueShutdown(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":true}`)
	started := make(chan struct{})
	writer := func(ctx context.Context, _ RunCoordinate, _ json.RawMessage) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	}
	q := makeTestQueue(t, pool, run, f, "shutting-down", writer)
	work, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- q.Serve(work, func(error) {}) }()
	waitQueueStarted(t, work, started, done)
	stop()
	if err := receiveQueueResult(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("服务未按上下文退出：%v", err)
	}
	verifyLeaseRows(t, ctx, pool, run, Running, 11)
	forceExpiry(t, ctx, pool, run)
	if got, err := q.ExpireNext(ctx); err != nil || got != run {
		t.Fatalf("没有在原纪元收口：%+v %v", got, err)
	}
	verifyLeaseRows(t, ctx, pool, run, RecoveryRequired, 12)
	verifySchedulerResult(t, ctx, pool, run, "", 0, false)
	assertQueueNext(t, ctx, q, RunCoordinate{})
}

func makeTestQueue(
	t *testing.T, pool *pgxpool.Pool, run RunCoordinate, f fixture, owner string, writer resultWriterFunc,
) *PersistentQueue {
	t.Helper()
	s := newTestScheduler(t, pool, f, writer)
	scope := QueueScope{TenantID: run.TenantID, EnvironmentRef: run.EnvironmentRef}
	q, err := NewPersistentQueue(s, scope, owner, 1200*time.Millisecond, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func storeTestQueueResult(context.Context, RunCoordinate, json.RawMessage) (string, error) {
	return schedulerResultRef, nil
}

func assertQueueNext(t *testing.T, ctx context.Context, q *PersistentQueue, want RunCoordinate) {
	t.Helper()
	if got, err := q.RunNext(ctx); err != nil || got != want {
		t.Fatalf("领取坐标 %+v，预期 %+v：%v", got, want, err)
	}
}

func waitQueueStarted(t *testing.T, ctx context.Context, started <-chan struct{}, done <-chan error) {
	t.Helper()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("未进入成果端口：%v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func receiveQueueResult(t *testing.T, ctx context.Context, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}

func queueLeaseUntil(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate) time.Time {
	t.Helper()
	const query = `SELECT lease_until FROM workflow_execution.workflow_run WHERE run_id=$1`
	var until time.Time
	if err := pool.QueryRow(ctx, query, run.RunID).Scan(&until); err != nil {
		t.Fatal(err)
	}
	return until
}

func awaitQueueRenewal(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, initial time.Time, ttl time.Duration,
) {
	t.Helper()
	check, cancel := context.WithTimeout(ctx, 4*ttl)
	defer cancel()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	// 用数据库时钟确认已过首次租约，而不是假设应用机和数据库同一时钟。
	const query = `SELECT clock_timestamp() >= $2 AND lease_until > clock_timestamp() AND lease_until > $2
FROM workflow_execution.workflow_run WHERE run_id=$1`
	for {
		select {
		case <-check.Done():
			t.Fatal("没有观察到数据库中的续租")
		case <-tick.C:
		}
		var renewed bool
		if err := pool.QueryRow(check, query, run.RunID, initial).Scan(&renewed); err != nil {
			t.Fatal(err)
		}
		if renewed {
			return
		}
	}
}
