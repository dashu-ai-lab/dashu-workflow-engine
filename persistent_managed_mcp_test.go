package workflowengine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"dashu-ai/workflow-engine/internal/application"
)

// managedProofFixture 使用真实运行主库查证各阶段的调用意图，但不签发真实委托或调用市场。
type managedProofFixture struct {
	t         *testing.T
	proofs    *PersistentNodeProofs
	canceller *PersistentCanceller
	fault     string
	calls     int
}

func (f *managedProofFixture) Resolve(_ context.Context, _ Dispatch,
	b application.MCPBinding,
) (application.MCPResolution, error) {
	return application.MCPResolution{Binding: b, ReadOnly: true, AuthorizationRef: "fixture-authorization",
		ResourceVersionRef: "fixture-resource-version", ToolRef: "fixture-tool"}, nil
}

func proofRequest(b application.MCPBinding, phase string) NodeProofRequest {
	return NodeProofRequest{RunCoordinate: b.Owner.RunCoordinate, Phase: phase,
		TaskID: b.TaskID, AttemptID: b.AttemptID, VersionID: b.VersionID, NodeExecutionID: b.NodeExecutionID,
		InvocationID: b.Intent.InvocationID, AuthorizationRef: b.Intent.AuthorizationRef,
		ResourceVersionRef: b.Intent.ResourceVersionRef, Action: b.Intent.Action, ToolRef: b.Intent.ToolRef}
}

func (f *managedProofFixture) Authorize(ctx context.Context,
	b application.MCPBinding,
) (application.AuthorizedMCP, error) {
	for _, phase := range []string{"ISSUE", "EXCHANGE"} {
		proof, err := f.proofs.Verify(ctx, proofRequest(b, phase))
		if err != nil || proof.ExecutionSubjectRef != b.Owner.OwnerRef {
			f.t.Fatalf("意图未按阶段提交：%s %v", phase, err)
		}
	}
	if f.fault == "revoke" {
		return nil, ErrPermission
	}
	if f.fault == "cancel-before-mark" {
		f.cancel(ctx, b)
	}
	return f, nil
}

func (f *managedProofFixture) cancel(ctx context.Context, b application.MCPBinding) {
	f.t.Helper()
	req := CancelRequest{Run: b.Owner.RunCoordinate, DecisionRef: "cancel-mcp"}
	acceptCancelTest(f.t, ctx, f.canceller, "cancel-original", req, 202)
}

func (f *managedProofFixture) Invoke(ctx context.Context, b application.MCPBinding,
	raw json.RawMessage,
) (application.MCPReceipt, error) {
	if f.fault == "cancel-before-verify" {
		f.cancel(ctx, b)
		if _, err := f.proofs.Verify(ctx, proofRequest(b, "VERIFY")); err == nil {
			f.t.Fatal("取消已提交时不得获得网关准入证明")
		}
		return application.MCPReceipt{}, ErrUnknown
	}
	proof, err := f.proofs.Verify(ctx, proofRequest(b, "VERIFY"))
	if err != nil || proof.ExecutionSubjectRef != b.Owner.OwnerRef || !matches(raw, b.Intent.RequestDigest) {
		f.t.Fatalf("网关阶段缺少原派发事实：%v", err)
	}
	f.calls++
	if f.fault == "cancel-inflight" {
		f.cancel(ctx, b)
	}
	if f.fault == "lost" {
		return application.MCPReceipt{}, ErrUnknown
	}
	if f.fault == "not-sent" {
		return application.MCPReceipt{Binding: b, Outcome: NotSent, EvidenceRef: "fixture-denial"}, nil
	}
	result := json.RawMessage(`{"id":"1","n":9007199254740993}`)
	return application.MCPReceipt{Binding: b, Outcome: Confirmed, EvidenceRef: "fixture-proof",
		ResultRef: "fixture-node-result", Result: result, ResultDigest: digest(f.t, string(result))}, nil
}

// TestPersistentManagedMCPPostgres 覆盖真实数据库提交顺序与同一原调用保留；
// 需要独立已迁移测试库，合成上游不构成 W1 真实市场验收。
func TestPersistentManagedMCPPostgres(t *testing.T) {
	dsn := os.Getenv("DASHU_WORKFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("仅在已迁移的临时 PostgreSQL 库测试")
	}
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	for _, tc := range []struct {
		fault, invocation string
		state             State
		want              error
		calls             int
	}{
		{"success", "CONFIRMED", Succeeded, nil, 1},
		{"not-sent", "NOT_SENT", Failed, ErrNotSent, 1},
		{"revoke", "INTENT", RecoveryRequired, ErrUnknown, 0},
		{"lost", "RECOVERY_REQUIRED", RecoveryRequired, ErrUnknown, 1},
		{"cancel-before-mark", "INTENT", Cancelling, ErrUnknown, 0},
		{"cancel-before-verify", "DISPATCHED", Cancelling, ErrUnknown, 0},
		{"cancel-inflight", "DISPATCHED", Cancelling, ErrUnknown, 1},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			run, source := seedScheduler(t, ctx, pool, orderGraph, orderManifest, `{"order_id":"1"}`)
			scheduler, stub, writes := newManagedTestScheduler(t, pool, source, tc.fault)
			ref, err := scheduler.Execute(ctx, run, "scheduler")
			if !errors.Is(err, tc.want) || (tc.want == nil) != (ref == schedulerResultRef) ||
				stub.calls != tc.calls {
				t.Fatalf("执行 ref=%q, err=%v, 发送=%d", ref, err, stub.calls)
			}
			wantWrites := 0
			if tc.want == nil {
				wantWrites = 1
			}
			if *writes != wantWrites {
				t.Fatalf("成果写入 %d，期望 %d", *writes, wantWrites)
			}
			original := verifyManagedInvocation(t, ctx, pool, run, tc.state, tc.invocation)
			if tc.state == Cancelling {
				forceExpiry(t, ctx, pool, run)
				if _, err := scheduler.leases.Expire(ctx, run); err != nil {
					t.Fatal(err)
				}
				recovered := verifyManagedInvocation(t, ctx, pool, run, RecoveryRequired, tc.invocation)
				if recovered != original {
					t.Fatal("取消收口不得替换原调用键")
				}
			}
			if _, err := scheduler.Execute(ctx, run, "other-scheduler"); !errors.Is(err, ErrConflict) {
				t.Fatalf("不得重新领取：%v", err)
			}
			run.Epoch++
			if _, err := scheduler.Execute(ctx, run, "other-scheduler"); !errors.Is(err, ErrSnapshot) {
				t.Fatalf("不得通过新纪元重跑受管图：%v", err)
			}
		})
	}
}

func newManagedTestScheduler(t *testing.T, pool *pgxpool.Pool, source fixture, fault string,
) (*PersistentScheduler, *managedProofFixture, *int) {
	t.Helper()
	proofs, err := NewPersistentNodeProofs(pool)
	if err != nil {
		t.Fatal(err)
	}
	stub := &managedProofFixture{t: t, proofs: proofs, fault: fault, canceller: newTestCanceller(t, pool, nil)}
	writes := new(int)
	writer := resultWriterFunc(func(_ context.Context, _ RunCoordinate, raw json.RawMessage) (string, error) {
		*writes++
		if string(raw) != `{"order":{"id":"1","n":9007199254740993}}` {
			t.Fatal("成果正文与原回执不一致")
		}
		return schedulerResultRef, nil
	})
	s, err := newManagedScheduler(pool, source, writer, stub)
	if err != nil {
		t.Fatal(err)
	}
	if s.canResume {
		t.Fatal("受管候选不能消费本地检查点恢复决定")
	}
	return s, stub, writes
}

func verifyManagedInvocation(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate,
	state State, invocation string,
) string {
	t.Helper()
	const query = `SELECT r.state, r.execution_epoch, i.state, i.invocation_id, i.idempotency_key
	FROM workflow_execution.workflow_run r JOIN workflow_execution.node_invocation i
	USING (tenant_id, environment_ref, run_id, execution_epoch)
	WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3`
	var got, callState, id, key string
	var epoch int64
	err := pool.QueryRow(ctx, query, run.TenantID, run.EnvironmentRef, run.RunID).
		Scan(&got, &epoch, &callState, &id, &key)
	if err != nil || got != string(state) || callState != invocation || epoch != 1 || key != id || !isRef(id) {
		t.Fatalf("原事实不一致：运行=%s 调用=%s 纪元=%d 错误=%v", got, callState, epoch, err)
	}
	return id
}
