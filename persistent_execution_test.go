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

// 未通过坐标语法校验的命令不得打开事务；注入空数据库接口会在意外调用时直接失败。
func TestExecutionOwnerRejectedBeforeWrite(t *testing.T) {
	store, err := NewPersistentExecution(struct{ StartDatabase }{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	owner := ExecutionOwner{}
	node := "11111111-1111-4111-8111-111111111111"
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"开启节点", func() error { _, err := store.OpenNode(ctx, owner, "lookup"); return err }},
		{"跳过节点", func() error { return store.SkipNode(ctx, owner, "lookup") }},
		{"派发", func() error { return store.MarkDispatched(ctx, owner, node, "invocation") }},
		{"未知回执", func() error {
			return store.RecordOutcome(ctx, owner, node, "invocation", Uncertain, "")
		}},
		{"完成节点", func() error { return store.FinishNode(ctx, owner, node, Succeeded, "result") }},
		{"成果意图", func() error { return store.beginResultWrite(ctx, owner, []byte(`{}`)) }},
		{"冻结运行", func() error { return store.freezeUnverifiedRun(ctx, owner) }},
		{"完成运行", func() error { return store.FinishRun(ctx, owner, Succeeded, "result") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); !errors.Is(err, ErrInput) {
				t.Fatalf("无效坐标应在事务前拒绝：%v", err)
			}
		})
	}
}

func TestPersistentExecutionPostgres(t *testing.T) {
	dsn := os.Getenv("KAIWU_WORKFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("仅在已迁移的临时 PostgreSQL 库测试")
	}
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
	defer stop()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	for _, tc := range []struct {
		name    string
		outcome InvocationOutcome
		final   State
	}{
		{"可信回执后可完成", Confirmed, Succeeded},
		{"确认未发送不可伪造成功", NotSent, Failed},
		{"外部结果未知冻结整条运行", Uncertain, RecoveryRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, owner, node := seedExecution(t, ctx, pool)
			invocation := raceIntents(t, ctx, store, owner, node)
			verifyInvocationOutcome(t, ctx, pool, store, owner, node, invocation, tc.outcome, tc.final)
		})
	}
}

func seedExecution(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool,
) (*PersistentExecution, ExecutionOwner, string) {
	t.Helper()
	run := seedLeaseRun(t, ctx, pool)
	leases, err := NewPersistentLeases(pool)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leases.Acquire(ctx, run, "scheduler", 20*time.Second); err != nil {
		t.Fatal(err)
	}
	store, err := NewPersistentExecution(pool)
	if err != nil {
		t.Fatal(err)
	}
	owner := ExecutionOwner{RunCoordinate: run, OwnerRef: "scheduler"}
	bad := owner
	bad.Epoch++
	if _, err := store.OpenNode(ctx, bad, "lookup"); !errors.Is(err, ErrConflict) {
		t.Fatalf("旧或未知纪元不允许写节点: %v", err)
	}
	node, err := store.OpenNode(ctx, owner, "lookup")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.OpenNode(ctx, owner, "lookup"); !errors.Is(err, ErrConflict) {
		t.Fatalf("重复编排节点开始未拒绝: %v", err)
	}
	return store, owner, node
}

func raceIntents(
	t *testing.T, ctx context.Context, store *PersistentExecution, owner ExecutionOwner, node string,
) string {
	t.Helper()
	type answer struct {
		id  string
		err error
	}
	const competitors = 8
	const hash = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	results, start := make(chan answer, competitors), make(chan struct{})
	for i := range competitors {
		go func() {
			<-start
			suffix := fmt.Sprintf("%s-%d", owner.RunID, i)
			v := InvocationIntent{
				InvocationID: suffix, AuthorizationRef: "proof-" + suffix,
				ResourceVersionRef: "orders-v1", Action: "lookup", ToolRef: "get_order",
				RequestDigest:  hash,
				IdempotencyKey: "key-" + suffix,
			}
			id, err := store.RecordIntent(ctx, owner, node, v)
			results <- answer{id, err}
		}()
	}
	close(start)
	var winner string
	for range competitors {
		a := <-results
		if errors.Is(a.err, ErrConflict) {
			continue
		}
		if a.err != nil || a.id == "" || winner != "" {
			t.Fatalf("必须只有一个意图: %+v", a)
		}
		winner = a.id
	}
	if winner == "" {
		t.Fatal("没有已提交意图")
	}
	return winner
}

func verifyInvocationOutcome(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *PersistentExecution,
	owner ExecutionOwner, node, invocation string, outcome InvocationOutcome, final State,
) {
	t.Helper()
	if err := store.FinishNode(ctx, owner, node, Succeeded, "result"); !errors.Is(err, ErrConflict) {
		t.Fatalf("未回执时不能结束节点: %v", err)
	}
	checkProof(t, ctx, pool, owner, node, invocation, false)
	if err := store.MarkDispatched(ctx, owner, node, invocation); err != nil {
		t.Fatal(err)
	}
	checkProof(t, ctx, pool, owner, node, invocation, true)
	if err := store.MarkDispatched(ctx, owner, node, invocation); !errors.Is(err, ErrConflict) {
		t.Fatalf("未阻止二次发送标记: %v", err)
	}
	evidence := "provider-receipt"
	if outcome == Uncertain {
		evidence = ""
		proveUnknownRollback(t, ctx, pool, store, owner, node, invocation)
	} else if err := store.RecordOutcome(ctx, owner, node, invocation, outcome, ""); !errors.Is(err, ErrInput) {
		t.Fatalf("无证据不应接受已知结果: %v", err)
	}
	if err := store.RecordOutcome(ctx, owner, node, invocation, outcome, evidence); err != nil {
		t.Fatal(err)
	}
	if outcome == Uncertain {
		verifyUncertain(t, ctx, pool, store, owner, node, invocation)
		return
	}
	if outcome == NotSent {
		if err := store.FinishNode(ctx, owner, node, Succeeded, "result"); !errors.Is(err, ErrConflict) {
			t.Fatalf("未发送不能记为成功: %v", err)
		}
	}
	if err := store.FinishNode(ctx, owner, node, final, ""); err != nil {
		t.Fatal(err)
	}
	verifyLeaseRows(t, ctx, pool, owner.RunCoordinate, Running, 4)
}

func checkProof(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, owner ExecutionOwner,
	node, invocation string, dispatched bool,
) {
	t.Helper()
	reader, err := NewPersistentNodeProofs(pool)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		phase string
		allow bool
		tool  string
	}{
		{"ISSUE", !dispatched, "get_order"},
		{"EXCHANGE", !dispatched, "get_order"},
		{"VERIFY", dispatched, "get_order"},
		{"VERIFY", false, "other_tool"},
	} {
		req := NodeProofRequest{
			RunCoordinate: owner.RunCoordinate, Phase: tc.phase, TaskID: "task", AttemptID: "try",
			VersionID:       "00000000-0000-4000-8000-000000000003",
			NodeExecutionID: node, InvocationID: invocation, AuthorizationRef: "proof-" + invocation,
			ResourceVersionRef: "orders-v1", Action: "lookup", ToolRef: tc.tool,
		}
		proof, err := reader.Verify(ctx, req)
		valid := err == nil && proof.ExecutionSubjectRef == owner.OwnerRef && !proof.CheckedAt.IsZero()
		if tc.allow && !valid || !tc.allow && !errors.Is(err, ErrPermission) {
			t.Fatalf("节点证明阶段=%s 已发送=%t 是否允许=%t，实际 %v", tc.phase, dispatched, tc.allow, err)
		}
	}
}

func proveUnknownRollback(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *PersistentExecution,
	owner ExecutionOwner, node, invocation string,
) {
	t.Helper()
	// 让冻结事务的第二条事件写失败，检查第一条事件、三个状态和租约一起回滚。
	const insert = `INSERT INTO workflow_execution.run_event (
    tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,occurred_at
) VALUES ($1,$2,$3,5,$4,'RUN_STATE','RUNNING',now())`
	args := []any{owner.TenantID, owner.EnvironmentRef, owner.RunID}
	if _, err := pool.Exec(ctx, insert, append(args, owner.Epoch)...); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordOutcome(ctx, owner, node, invocation, Uncertain, ""); err == nil ||
		errors.Is(err, ErrConflict) {
		t.Fatalf("预期事件写冲突导致事务回滚: %v", err)
	}
	const remove = `DELETE FROM workflow_execution.run_event
WHERE tenant_id=$1 AND environment_ref=$2 AND run_id=$3 AND event_seq=5`
	if _, err := pool.Exec(ctx, remove, args...); err != nil {
		t.Fatal(err)
	}
	verifyLeaseRows(t, ctx, pool, owner.RunCoordinate, Running, 3)
	checkProof(t, ctx, pool, owner, node, invocation, true)
}

func verifyUncertain(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *PersistentExecution,
	owner ExecutionOwner, node, invocation string,
) {
	t.Helper()
	if err := store.MarkDispatched(ctx, owner, node, invocation); !errors.Is(err, ErrConflict) {
		t.Fatalf("未知结果不允许重发: %v", err)
	}
	if _, err := store.OpenNode(ctx, owner, "next"); !errors.Is(err, ErrConflict) {
		t.Fatalf("待核对期间不得开启下一节点: %v", err)
	}
	verifyLeaseRows(t, ctx, pool, owner.RunCoordinate, RecoveryRequired, 5)
	const query = `SELECT i.state,n.state, prev.kind, last.kind
FROM workflow_execution.node_invocation i
JOIN workflow_execution.node_execution n USING (tenant_id,environment_ref,run_id,node_execution_id,execution_epoch)
JOIN workflow_execution.run_event prev ON prev.run_id=i.run_id AND prev.event_seq=4
JOIN workflow_execution.run_event last ON last.run_id=i.run_id AND last.event_seq=5
WHERE i.tenant_id=$1 AND i.environment_ref=$2 AND i.invocation_id=$3`
	var invocationState, nodeState, prev, last string
	err := pool.QueryRow(ctx, query, owner.TenantID, owner.EnvironmentRef, invocation).
		Scan(&invocationState, &nodeState, &prev, &last)
	if err != nil || invocationState != string(Uncertain) || nodeState != string(RecoveryRequired) ||
		prev != "NODE_STATE" || last != "RUN_STATE" {
		t.Fatalf("未知状态或事件顺序有误：%s %s %s %s %v", invocationState, nodeState, prev, last, err)
	}
}
