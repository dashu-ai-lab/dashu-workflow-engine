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

type cancelGuardFunc func(context.Context, string, CancelRequest) error

func (f cancelGuardFunc) AuthorizeCancel(ctx context.Context, caller string, r CancelRequest) error {
	return f(ctx, caller, r)
}

func TestPersistentCancelAndDeadlinePostgres(t *testing.T) {
	dsn := os.Getenv("DASHU_WORKFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("仅在已迁移的临时 PostgreSQL 库测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	for _, tc := range []struct {
		name string
		run  func(*testing.T, context.Context, *pgxpool.Pool)
	}{
		{"取消并发原键重放、授权与新键无操作", testCancelReplay},
		{"排队取消与领取竞争", testCancelClaimRace},
		{"本地活动节点安全取消并阻断写入", testCancelLocalNodes},
		{"成果意图已登记时禁止伪造取消完成", testCancelDuringResult},
		{"外部调用已派发时保留原事实", testCancelDuringInvocation},
		{"取消事件失败完整回滚", testCancelRollback},
		{"排队截止终态与不确定历史分离", testQueuedDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, ctx, pool) })
	}
}

func newTestCanceller(t *testing.T, pool *pgxpool.Pool, g CancelGuard) *PersistentCanceller {
	t.Helper()
	if g == nil {
		g = cancelGuardFunc(func(context.Context, string, CancelRequest) error { return nil })
	}
	c, err := NewPersistentCanceller(pool, g)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func testCancelReplay(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	run := seedLeaseRun(t, ctx, pool)
	c := newTestCanceller(t, pool, nil)
	req := CancelRequest{Run: run, DecisionRef: "decision-1"}
	type answer struct {
		receipt CancelReceipt
		err     error
	}
	const workers = 8
	results, start := make(chan answer, workers), make(chan struct{})
	for range workers {
		go func() {
			<-start
			r, err := c.Cancel(ctx, "governance", "same-key", req)
			results <- answer{r, err}
		}()
	}
	close(start)
	winner := <-results
	if winner.err != nil || winner.receipt.OperationID == "" || winner.receipt.HTTPStatus != 202 {
		t.Fatalf("取消未受理：%+v %v", winner.receipt, winner.err)
	}
	for range workers - 1 {
		a := <-results
		if a.err != nil || a.receipt != winner.receipt {
			t.Fatalf("必须读回同一受理回执：%+v %v", a.receipt, a.err)
		}
	}
	verifyLeaseRows(t, ctx, pool, run, Cancelled, 3)
	verifyCancelReplayRules(t, ctx, pool, c, req, winner.receipt)
}

func verifyCancelReplayRules(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, c *PersistentCanceller,
	req CancelRequest, first CancelReceipt,
) {
	t.Helper()
	x := req
	x.DecisionRef = "different-decision"
	if _, err := c.Cancel(ctx, "governance", "same-key", x); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("同键异参未拒绝：%v", err)
	}
	x.Run.Epoch++
	if _, err := c.Cancel(ctx, "governance", "future-epoch", x); !errors.Is(err, ErrConflict) {
		t.Fatalf("错误纪元未拒绝：%v", err)
	}
	noop := acceptCancelTest(t, ctx, c, "new-key", req, 200)
	if noop.Status != "NOOP" || noop.OperationID == first.OperationID {
		t.Fatalf("新键应记录自己的 NOOP 事实：%+v", noop)
	}
	disallowed := newTestCanceller(t, pool, cancelGuardFunc(func(context.Context, string, CancelRequest) error {
		return ErrPermission
	}))
	if _, err := disallowed.Cancel(ctx, "governance", "same-key", req); !errors.Is(err, ErrPermission) {
		t.Fatalf("重放也必须校验当前授权：%v", err)
	}
	verifyLeaseRows(t, ctx, pool, req.Run, Cancelled, 3)
}

func testCancelClaimRace(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	run := seedLeaseRun(t, ctx, pool)
	c := newTestCanceller(t, pool, nil)
	leases, err := NewPersistentLeases(pool)
	if err != nil {
		t.Fatal(err)
	}
	start, claimed := make(chan struct{}), make(chan error, 1)
	go func() {
		<-start
		_, err := leases.Acquire(ctx, run, "race-worker", time.Second)
		claimed <- err
	}()
	close(start)
	acceptCancelTest(t, ctx, c, "race", CancelRequest{Run: run, DecisionRef: "decide-race"}, 202)
	seq := int64(3)
	if err := <-claimed; err == nil {
		seq++
	} else if !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	verifyLeaseRows(t, ctx, pool, run, Cancelled, seq)
}

func testCancelLocalNodes(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	store, owner, node := seedExecution(t, ctx, pool)
	c := newTestCanceller(t, pool, nil)
	acceptCancelTest(t, ctx, c, "cancel", CancelRequest{Run: owner.RunCoordinate, DecisionRef: "cancel-local"}, 202)
	verifyLeaseRows(t, ctx, pool, owner.RunCoordinate, Cancelled, 6)
	var state string
	const query = `SELECT state FROM workflow_execution.node_execution WHERE node_execution_id=$1`
	if err := pool.QueryRow(ctx, query, node).Scan(&state); err != nil || state != string(Cancelled) {
		t.Fatalf("活动本地节点应原子关闭：%s %v", state, err)
	}
	if err := store.beginResultWrite(ctx, owner, []byte(`{}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("取消后旧持有者不得发起成果写入：%v", err)
	}
	if _, err := store.OpenNode(ctx, owner, "next"); !errors.Is(err, ErrConflict) {
		t.Fatalf("取消后不得派发新节点：%v", err)
	}
}

func testCancelDuringResult(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":true}`)
	c := newTestCanceller(t, pool, nil)
	req := CancelRequest{Run: run, DecisionRef: "staging-started"}
	writer := func(ctx context.Context, _ RunCoordinate, _ json.RawMessage) (string, error) {
		// 成果端口已调用，模拟其返回之前收到业务取消；引擎不能宣称没有写入。
		acceptCancelTest(t, ctx, c, "cancel-writing", req, 202)
		acceptCancelTest(t, ctx, c, "cancel-writing-again", req, 200)
		return schedulerResultRef, nil
	}
	s := newTestScheduler(t, pool, f, resultWriterFunc(writer))
	if ref, err := s.Execute(ctx, run, "worker"); ref != "" || !errors.Is(err, ErrUnknown) {
		t.Fatalf("取消后不得发布可能已有的成果：%q %v", ref, err)
	}
	assertCancelNeedsReconciliation(t, ctx, pool, run, 12)
}

func testCancelDuringInvocation(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	store, owner, node := seedExecution(t, ctx, pool)
	inv := raceIntents(t, ctx, store, owner, node)
	if err := store.MarkDispatched(ctx, owner, node, inv); err != nil {
		t.Fatal(err)
	}
	c := newTestCanceller(t, pool, nil)
	acceptCancelTest(t, ctx, c, "cancel-sent", CancelRequest{Run: owner.RunCoordinate, DecisionRef: "at-risk"}, 202)
	if _, err := store.OpenNode(ctx, owner, "next"); !errors.Is(err, ErrConflict) {
		t.Fatalf("正在取消也不得派发新节点：%v", err)
	}
	assertCancelNeedsReconciliation(t, ctx, pool, owner.RunCoordinate, 4)
	var state string
	const query = `SELECT state FROM workflow_execution.node_invocation WHERE invocation_id=$1`
	if err := pool.QueryRow(ctx, query, inv).Scan(&state); err != nil || state != "DISPATCHED" {
		t.Fatalf("不得伪造已派发调用的回执：%q %v", state, err)
	}
}

func assertCancelNeedsReconciliation(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, seq int64,
) {
	t.Helper()
	verifyLeaseRows(t, ctx, pool, run, Cancelling, seq)
	forceExpiry(t, ctx, pool, run)
	leases, err := NewPersistentLeases(pool)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := leases.Expire(ctx, run); err != nil || v.Epoch != run.Epoch {
		t.Fatalf("未知执行必须保留原纪元：%+v %v", v, err)
	}
	verifyLeaseRows(t, ctx, pool, run, RecoveryRequired, seq+1)
	verifySchedulerResult(t, ctx, pool, run, "", 0, false)
}

func testCancelRollback(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	run := seedLeaseRun(t, ctx, pool)
	const conflict = `INSERT INTO workflow_execution.run_event (
    tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,occurred_at
) VALUES ($1,$2,$3,3,1,'RUN_STATE','QUEUED',now())`
	if _, err := pool.Exec(ctx, conflict, run.TenantID, run.EnvironmentRef, run.RunID); err != nil {
		t.Fatal(err)
	}
	c := newTestCanceller(t, pool, nil)
	req := CancelRequest{Run: run, DecisionRef: "roll-back"}
	if v, err := c.Cancel(ctx, "governance", "retry", req); err == nil || v.OperationID != "" {
		t.Fatalf("状态事件失败不能返回回执：%+v %v", v, err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM workflow_execution.run_event WHERE run_id=$1 AND event_seq=3`,
		run.RunID); err != nil {
		t.Fatal(err)
	}
	verifyLeaseRows(t, ctx, pool, run, Queued, 1)
	acceptCancelTest(t, ctx, c, "retry", req, 202)
	verifyLeaseRows(t, ctx, pool, run, Cancelled, 3)
}

func testQueuedDeadline(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	for _, tc := range []struct {
		name  string
		epoch int64
		state State
		code  int
	}{
		{"首纪元从未执行", 1, Failed, QueueDeadlineFailureCode},
		{"较高纪元有待核对历史", 2, RecoveryRequired, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":true}`)
			const age = `UPDATE workflow_execution.workflow_run SET execution_epoch=$2,
    created_at=clock_timestamp()-interval '1 minute', deadline_at=clock_timestamp()-interval '1 second' WHERE run_id=$1`
			if _, err := pool.Exec(ctx, age, run.RunID, tc.epoch); err != nil {
				t.Fatal(err)
			}
			run.Epoch = tc.epoch
			q := makeTestQueue(t, pool, run, f, "reaper", storeTestQueueResult)
			assertQueueNext(t, ctx, q, RunCoordinate{})
			if got, err := q.ExpireQueuedNext(ctx); err != nil || got != run {
				t.Fatalf("到期收口：%+v %v", got, err)
			}
			verifyLeaseRows(t, ctx, pool, run, tc.state, 2)
			verifyDeadlineCode(t, ctx, pool, run, tc.code)
			if got, err := q.ExpireQueuedNext(ctx); err != nil || got.RunID != "" {
				t.Fatalf("不应重复收口：%+v %v", got, err)
			}
		})
	}
}

func verifyDeadlineCode(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, want int) {
	t.Helper()
	const query = `SELECT coalesce(r.failure_code,0),coalesce(e.failure_code,0)
FROM workflow_execution.workflow_run r JOIN workflow_execution.run_event e
    ON e.run_id=r.run_id AND e.event_seq=r.event_seq WHERE r.run_id=$1`
	var code, eventCode int
	err := pool.QueryRow(ctx, query, run.RunID).Scan(&code, &eventCode)
	if err != nil || code != want || eventCode != want {
		t.Fatalf("运行失败码 %d，事件失败码 %d，预期 %d：%v", code, eventCode, want, err)
	}
}

func acceptCancelTest(
	t *testing.T, ctx context.Context, c *PersistentCanceller, key string, req CancelRequest, http int,
) CancelReceipt {
	t.Helper()
	r, err := c.Cancel(ctx, "governance", key, req)
	if err != nil || r.HTTPStatus != http || r.RunID != req.Run.RunID || r.OperationID == "" || r.Kind != "CANCEL" {
		t.Fatalf("取消回执不符：%+v %v", r, err)
	}
	return r
}
