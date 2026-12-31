package workflowengine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPersistentStartPostgres(t *testing.T) {
	dsn := os.Getenv("DASHU_WORKFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("仅在已迁移的独立 PostgreSQL 测试库运行")
	}
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
	defer stop()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	for _, tc := range []struct {
		name         string
		varyAttempt  bool
		varyKey      bool
		wantRejected int
		wantReceipts int
	}{
		{"同键同尝试复用回执", false, false, 0, 1},
		{"多键同尝试复用运行", false, true, 0, 8},
		{"同键跨尝试仅接受一次", true, false, 7, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := NewPersistentStarter(pool, guard{})
			if err != nil {
				t.Fatal(err)
			}
			d := makePersistentRequest(t)
			requests := make([]startTestRequest, 8)
			for i := range requests {
				requests[i] = startTestRequest{key: "original", dispatch: d}
				if tc.varyAttempt {
					requests[i].dispatch.AttemptID = fmt.Sprintf("attempt-%d", i)
				}
				if tc.varyKey {
					requests[i].key = fmt.Sprintf("key-%d", i)
				}
			}
			got, rejected := concurrentStarts(t, ctx, s, requests)
			if rejected != tc.wantRejected {
				t.Fatalf("拒绝次数 %d，预期 %d", rejected, tc.wantRejected)
			}
			verifyStartRows(t, ctx, pool, d.TenantID, tc.wantReceipts)
			// 新池和新实例均无原请求内存，检验从 PostgreSQL 恢复原回执。
			verifyReconnect(t, ctx, dsn, got)
		})
	}
	t.Run("首事件失败回滚且能用原键重试", func(t *testing.T) { testStartRollback(t, ctx, pool) })
}

// 只注入首事件错误，运行和回执仍由真实 PostgreSQL 事务写入及回滚。
type failStartEventDB struct{ StartDatabase }
type failStartEventTx struct{ pgx.Tx }

var errTestStartEvent = errors.New("测试注入首事件写入失败")

func (db failStartEventDB) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	tx, err := db.StartDatabase.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return failStartEventTx{Tx: tx}, nil
}

func (tx failStartEventTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.Contains(sql, "INSERT INTO workflow_execution.run_event") {
		return pgconn.CommandTag{}, errTestStartEvent
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

func testStartRollback(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	d := makePersistentRequest(t)
	broken, err := NewPersistentStarter(failStartEventDB{StartDatabase: pool}, guard{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := broken.Start(ctx, "governance", "retry", d)
	if !errors.Is(err, errTestStartEvent) || r != (StartReceipt{}) {
		t.Fatalf("首事件失败不应交付回执：%+v %v", r, err)
	}
	runs, ops, events, watermark := countStartRows(t, ctx, pool, d.TenantID)
	if runs != 0 || ops != 0 || events != 0 || watermark != 0 {
		t.Fatalf("首事件失败后残留运行=%d 回执=%d 事件=%d 水位=%d", runs, ops, events, watermark)
	}
	retry, err := NewPersistentStarter(pool, guard{})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := retry.Start(ctx, "governance", "retry", d); err != nil || r.OperationID == "" {
		t.Fatalf("原键重试应正常提交：%+v %v", r, err)
	}
	verifyStartRows(t, ctx, pool, d.TenantID, 1)
}

type startTestRequest struct {
	key      string
	dispatch Dispatch
}

type startTestResult struct {
	request startTestRequest
	receipt StartReceipt
	err     error
}

func concurrentStarts(
	t *testing.T, ctx context.Context, starter *PersistentStarter, requests []startTestRequest,
) (startTestResult, int) {
	t.Helper()
	results := make(chan startTestResult, len(requests))
	ready := make(chan struct{})
	var wg sync.WaitGroup
	for _, req := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-ready
			got, err := starter.Start(ctx, "governance", req.key, req.dispatch)
			results <- startTestResult{req, got, err}
		}()
	}
	close(ready)
	wg.Wait()
	close(results)
	var first startTestResult
	var rejected int
	for result := range results {
		if errors.Is(result.err, ErrConflict) {
			rejected++
			continue
		}
		if result.err != nil {
			t.Fatal(result.err)
		}
		if first.receipt.RunID == "" {
			first = result
		}
		if result.receipt.RunID != first.receipt.RunID || result.receipt.Status != "ACCEPTED" {
			t.Fatalf("未复用权威运行：%+v", result.receipt)
		}
	}
	if first.receipt.OperationID == "" {
		t.Fatal("没有已受理回执")
	}
	return first, rejected
}

func verifyReconnect(t *testing.T, ctx context.Context, dsn string, first startTestResult) {
	t.Helper()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	s, err := NewPersistentStarter(pool, guard{})
	if err != nil {
		t.Fatal(err)
	}
	d := first.request.dispatch
	d.GrantRef = "replacement-grant"
	got, err := s.Start(ctx, "governance", first.request.key, d)
	if err != nil || got != first.receipt {
		t.Fatalf("重连后未读回相同回执：%+v %v", got, err)
	}
	d.InputRef = "another-input"
	if _, err := s.Start(ctx, "governance", first.request.key, d); !errors.Is(err, ErrConflict) {
		t.Fatalf("同键异参未拒绝：%v", err)
	}
}

func makePersistentRequest(t *testing.T) Dispatch {
	t.Helper()
	_, d := newFixture(t, orderGraph, orderManifest, `{"order_id":"1"}`)
	tenant, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	d.TenantID = tenant
	d.Binding.WorkflowID = "00000000-0000-4000-8000-000000000002"
	d.Binding.VersionID = "00000000-0000-4000-8000-000000000003"
	return d
}

func openTestPool(t *testing.T, ctx context.Context, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal("无法建立测试库连接池")
	}
	return pool
}

func verifyStartRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenant string, receipts int) {
	t.Helper()
	runs, ops, events, watermark := countStartRows(t, ctx, pool, tenant)
	if runs != 1 || ops != receipts || events != 1 || watermark != 1 {
		t.Fatalf("运行=%d 回执=%d 事件=%d 水位=%d", runs, ops, events, watermark)
	}
}

func countStartRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenant string) (int, int, int, int) {
	t.Helper()
	const query = `SELECT
    (SELECT count(*) FROM workflow_execution.workflow_run WHERE tenant_id = $1),
    (SELECT count(*) FROM workflow_execution.run_operation WHERE tenant_id = $1),
    (SELECT count(*) FROM workflow_execution.run_event WHERE tenant_id = $1),
    (SELECT coalesce(max(event_seq), 0) FROM workflow_execution.workflow_run WHERE tenant_id = $1)`
	var runs, ops, events, watermark int
	if err := pool.QueryRow(ctx, query, tenant).Scan(&runs, &ops, &events, &watermark); err != nil {
		t.Fatal(err)
	}
	return runs, ops, events, watermark
}
