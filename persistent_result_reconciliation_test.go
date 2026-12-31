package workflowengine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/infrastructure/postgres"
)

type resultReconciliationGuardFunc func(context.Context, string, ResultReconciliationRequest) error

func (f resultReconciliationGuardFunc) AuthorizeResultReconciliation(
	ctx context.Context, caller string, req ResultReconciliationRequest,
) error {
	return f(ctx, caller, req)
}

type resultProofReaderFunc func(context.Context, RunCoordinate, string) (CommittedResultProof, error)

func (f resultProofReaderFunc) ReadCommittedResult(
	ctx context.Context, run RunCoordinate, proof string,
) (CommittedResultProof, error) {
	return f(ctx, run, proof)
}

func TestPersistentResultReconciliationPostgres(t *testing.T) {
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
		test func(*testing.T, context.Context, *pgxpool.Pool)
	}{
		{"同纪元提交、并发重放及一次性决定", testResultReconciliationCommit},
		{"缺失摘要、错配证明、跨范围及治理拒绝", testResultReconciliationRejects},
		{"原事件、成果和决定同时回滚", testResultReconciliationRollback},
		{"成果在途取消先提交", testResultReconciliationCancellation},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.test(t, ctx, pool) })
	}
}

// 成果替身保存权威证明后故意丢失响应，且在出站回调内读取已经提交的原字节摘要。
func seedResultReconciliation(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, onWrite func(RunCoordinate), tenant ...string,
) (ResultReconciliationRequest, *PersistentScheduler) {
	t.Helper()
	d := makePersistentRequest(t)
	if len(tenant) > 0 {
		d.TenantID = tenant[0]
		var err error
		d.AttemptID, err = newID()
		if err != nil {
			t.Fatal(err)
		}
	}
	run, f := seedSchedulerRequest(t, ctx, pool, d, branchGraph, `[]`, `{"use_left":true}`)
	proof := CommittedResultProof{Run: run, ResultRef: schedulerResultRef, ProofRef: "commit-proof-1"}
	calls := 0
	writer := resultWriterFunc(func(ctx context.Context, r RunCoordinate, raw json.RawMessage) (string, error) {
		calls++
		proof.OutputDigest = resultWriteDigest(raw)
		var digest string
		const query = `SELECT result_write_digest::text FROM workflow_execution.workflow_run WHERE run_id=$1`
		if err := pool.QueryRow(ctx, query, r.RunID).Scan(&digest); err != nil || digest != proof.OutputDigest {
			t.Fatalf("成果出站前未提交原摘要：%q %v", digest, err)
		}
		if r != run || string(raw) != `{"chosen":true}` {
			t.Fatalf("成果坐标或字节错误：%+v %s", r, raw)
		}
		if onWrite != nil {
			onWrite(r)
		}
		return "", context.DeadlineExceeded
	})
	s := newTestScheduler(t, pool, f, writer)
	if ref, err := s.Execute(ctx, run, "scheduler"); !errors.Is(err, ErrUnknown) || ref != "" || calls != 1 {
		t.Fatalf("响应丢失后应保留未知：%q %v，调用 %d 次", ref, err, calls)
	}
	return ResultReconciliationRequest{Expected: proof, DecisionRef: "reconcile-decision-1"}, s
}

func newTestResultReconciler(
	t *testing.T, pool *pgxpool.Pool, proof *CommittedResultProof, denied *bool,
) *PersistentResultReconciler {
	t.Helper()
	guard := resultReconciliationGuardFunc(func(
		_ context.Context, caller string, _ ResultReconciliationRequest,
	) error {
		if caller != "governance" || (denied != nil && *denied) {
			return ErrPermission
		}
		return nil
	})
	read := func(_ context.Context, run RunCoordinate, ref string) (CommittedResultProof, error) {
		if proof == nil || proof.Run != run || proof.ProofRef != ref {
			return CommittedResultProof{}, context.DeadlineExceeded
		}
		return *proof, nil
	}
	s, err := NewPersistentResultReconciler(pool, guard, resultProofReaderFunc(read))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func testResultReconciliationCommit(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	req, scheduler := seedResultReconciliation(t, ctx, pool, nil)
	run := req.Expected.Run
	verifyLeaseRows(t, ctx, pool, run, RecoveryRequired, 12)
	executor := pool
	if dsn := os.Getenv("DASHU_WORKFLOW_RUNTIME_TEST_DSN"); dsn != "" {
		executor = openTestPool(t, ctx, dsn)
		defer executor.Close()
	}
	s := newTestResultReconciler(t, executor, &req.Expected, nil)
	const key = "result-reconcile"
	var wg sync.WaitGroup
	replies := make([]CommandReceipt, 8)
	for i := range replies {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var err error
			replies[i], err = s.ReconcileResult(ctx, "governance", key, req)
			if err != nil {
				t.Errorf("并发原键调用失败：%v", err)
			}
		}()
	}
	wg.Wait()
	for _, got := range replies {
		if got != replies[0] || got.OperationID == "" || got.RunID != run.RunID ||
			got.Kind != "RECONCILE_RESULT" {
			t.Fatalf("原回执不同：%+v %+v", got, replies[0])
		}
	}
	verifyResultReconciliationReplay(t, ctx, pool, req, key, replies[0])
	verifyLeaseRows(t, ctx, pool, run, Succeeded, 14)
	verifySchedulerResult(t, ctx, pool, run, schedulerResultRef, 1, false)
	verifySchedulerBranch(t, ctx, pool, run, "right")
	if ref, err := scheduler.Execute(ctx, run, "different-owner"); !errors.Is(err, ErrConflict) || ref != "" {
		t.Fatalf("对账后不能重跑：%q %v", ref, err)
	}
	other, _ := seedResultReconciliation(t, ctx, pool, nil, run.TenantID)
	// 同一作用域另一运行不可消费同一决定，即使替身意外放行。
	other.DecisionRef = req.DecisionRef
	otherReconciler := newTestResultReconciler(t, executor, &other.Expected, nil)
	_, err := otherReconciler.ReconcileResult(ctx, "governance", "other-key", other)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("不可重用决定：%v", err)
	}
	verifySchedulerResult(t, ctx, pool, other.Expected.Run, "", 0, false)
}

func verifyResultReconciliationReplay(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool,
	req ResultReconciliationRequest, key string, want CommandReceipt,
) {
	t.Helper()
	denied := false
	s := newTestResultReconciler(t, pool, nil, &denied)
	if got, err := s.ReconcileResult(ctx, "governance", key, req); err != nil || got != want {
		t.Fatalf("无成果查询服务时不能丢失已提交回执：%+v %v", got, err)
	}
	changed := req
	changed.Expected.ResultRef = "different-result"
	if _, err := s.ReconcileResult(ctx, "governance", key, changed); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("同键异参未拒绝：%v", err)
	}
	denied = true
	if _, err := s.ReconcileResult(ctx, "governance", key, req); !errors.Is(err, ErrPermission) {
		t.Fatalf("拒绝授权后不能重放：%v", err)
	}
	var proofRef string
	const query = `SELECT result_proof_ref::text FROM workflow_execution.run_operation WHERE operation_id=$1`
	if err := pool.QueryRow(ctx, query, want.OperationID).Scan(&proofRef); err != nil ||
		proofRef != req.Expected.ProofRef {
		t.Fatalf("内部证明缺失：%q %v", proofRef, err)
	}
	r := req.Expected.Run
	scope := application.QueryScope{TenantID: r.TenantID, EnvironmentRef: r.EnvironmentRef}
	reader := postgres.RunReader{DB: pool}
	_, err := reader.ReadOperation(ctx, scope, want.OperationID)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("内部回执不能由 HTTP 读到：%v", err)
	}
}

func testResultReconciliationRejects(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	for _, tc := range []struct {
		name   string
		change func(*ResultReconciliationRequest, *CommittedResultProof)
		legacy bool
		want   error
	}{
		{"错摘要", func(_ *ResultReconciliationRequest, p *CommittedResultProof) {
			p.OutputDigest = resultWriteDigest([]byte(`{"different":true}`))
		}, false, ErrUnknown},
		{"双方一致但不匹配原摘要", func(r *ResultReconciliationRequest, p *CommittedResultProof) {
			r.Expected.OutputDigest = resultWriteDigest([]byte(`{"different":true}`))
			*p = r.Expected
		}, false, ErrConflict},
		{"成果证明缺失", func(_ *ResultReconciliationRequest, p *CommittedResultProof) {
			p.ProofRef = "unavailable"
		}, false, ErrUnknown},
		{"错成果引用", func(_ *ResultReconciliationRequest, p *CommittedResultProof) {
			p.ResultRef = "different-result"
		}, false, ErrUnknown},
		{"范围不符", func(r *ResultReconciliationRequest, p *CommittedResultProof) {
			r.Expected.Run.EnvironmentRef = "other-env"
			*p = r.Expected
		}, false, ErrConflict},
		{"过时纪元", func(r *ResultReconciliationRequest, p *CommittedResultProof) {
			r.Expected.Run.Epoch++
			*p = r.Expected
		}, false, ErrConflict},
		{"历史无原摘要", nil, true, ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := seedResultReconciliation(t, ctx, pool, nil)
			original := req.Expected.Run
			proof := req.Expected
			if tc.change != nil {
				tc.change(&req, &proof)
			}
			if tc.legacy {
				const clear = `UPDATE workflow_execution.workflow_run
SET result_write_digest=NULL WHERE run_id=$1`
				if _, err := pool.Exec(ctx, clear, original.RunID); err != nil {
					t.Fatal(err)
				}
			}
			s := newTestResultReconciler(t, pool, &proof, nil)
			if _, err := s.ReconcileResult(ctx, "governance", "reconcile", req); !errors.Is(err, tc.want) {
				t.Fatalf("期望拒绝 %v，得到 %v", tc.want, err)
			}
			verifyResultUnchanged(t, ctx, pool, original, 12)
		})
	}
}

func verifyResultUnchanged(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, seq int64) {
	t.Helper()
	verifyLeaseRows(t, ctx, pool, run, RecoveryRequired, seq)
	verifySchedulerResult(t, ctx, pool, run, "", 0, false)
	var count int
	const q = `SELECT count(*) FROM workflow_execution.run_operation WHERE run_id=$1 AND kind='RECONCILE_RESULT'`
	if err := pool.QueryRow(ctx, q, run.RunID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("无权对账不应占用回执：%d %v", count, err)
	}
}

func testResultReconciliationRollback(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	req, _ := seedResultReconciliation(t, ctx, pool, nil)
	r := req.Expected.Run
	const collide = `INSERT INTO workflow_execution.run_event
    (tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,occurred_at)
VALUES ($1,$2,$3,14,$4,'RUN_STATE','QUEUED',now())`
	if _, err := pool.Exec(ctx, collide, r.TenantID, r.EnvironmentRef, r.RunID, r.Epoch); err != nil {
		t.Fatal(err)
	}
	s := newTestResultReconciler(t, pool, &req.Expected, nil)
	if got, err := s.ReconcileResult(ctx, "governance", "rollback-key", req); err == nil || got.OperationID != "" {
		t.Fatalf("事件冲突不应返回回执：%+v %v", got, err)
	}
	const remove = `DELETE FROM workflow_execution.run_event WHERE run_id=$1 AND event_seq=14`
	if _, err := pool.Exec(ctx, remove, r.RunID); err != nil {
		t.Fatal(err)
	}
	verifyResultUnchanged(t, ctx, pool, r, 12)
	if _, err := s.ReconcileResult(ctx, "governance", "rollback-key", req); err != nil {
		t.Fatalf("事务回滚后未释放原键及决定：%v", err)
	}
	verifySchedulerResult(t, ctx, pool, r, schedulerResultRef, 1, false)
}

func testResultReconciliationCancellation(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	guard := cancelGuardFunc(func(context.Context, string, CancelRequest) error { return nil })
	c, err := NewPersistentCanceller(pool, guard)
	if err != nil {
		t.Fatal(err)
	}
	req, s := seedResultReconciliation(t, ctx, pool, func(run RunCoordinate) {
		cr := CancelRequest{Run: run, DecisionRef: "cancel-in-flight"}
		if _, err := c.Cancel(ctx, "governance", "cancel-key", cr); err != nil {
			t.Fatal(err)
		}
	})
	r := req.Expected.Run
	forceExpiry(t, ctx, pool, r)
	if view, err := s.leases.Expire(ctx, r); err != nil || view.State != RecoveryRequired {
		t.Fatalf("取消在途过期应待核对：%+v %v", view, err)
	}
	reconciler := newTestResultReconciler(t, pool, &req.Expected, nil)
	if _, err := reconciler.ReconcileResult(ctx, "governance", "post-cancel", req); !errors.Is(err, ErrConflict) {
		t.Fatalf("已受理取消必须阻断发布：%v", err)
	}
	verifyResultUnchanged(t, ctx, pool, r, 13)
}
