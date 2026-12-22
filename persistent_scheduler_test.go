package workflowengine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type resultWriterFunc func(context.Context, RunCoordinate, json.RawMessage) (string, error)

func (f resultWriterFunc) StoreResult(ctx context.Context, run RunCoordinate, output json.RawMessage) (string, error) {
	return f(ctx, run, output)
}

const schedulerResultRef = "managed-result-v1"

func TestPersistentSchedulerPostgres(t *testing.T) {
	dsn := os.Getenv("KAIWU_WORKFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("仅在已迁移的临时 PostgreSQL 库测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := openTestPool(t, ctx, dsn)
	defer pool.Close()
	for _, tc := range []struct {
		name string
		run  func(*testing.T, context.Context, *pgxpool.Pool, string)
	}{
		{"持久分支和成果回读", testSchedulerBranches},
		{"版本和双摘要校验", testSchedulerRejects},
		{"成果未知、租约失效及终态回滚", testSchedulerResultFailures},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, ctx, pool, dsn) })
	}
}

func seedScheduler(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, graph, manifest, input string,
) (RunCoordinate, fixture) {
	t.Helper()
	return seedSchedulerRequest(t, ctx, pool, makePersistentRequest(t), graph, manifest, input)
}

func seedSchedulerRequest(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, d Dispatch, graph, manifest, input string,
) (RunCoordinate, fixture) {
	t.Helper()
	graph = strings.Replace(graph, `"workflow_id":"orders"`, `"workflow_id":"`+d.Binding.WorkflowID+`"`, 1)
	f, req := newFixture(t, graph, manifest, input)
	d.Binding.DefinitionDigest, d.Binding.ManifestDigest = req.Binding.DefinitionDigest, req.Binding.ManifestDigest
	f.version.WorkflowID, f.version.VersionID = d.Binding.WorkflowID, d.Binding.VersionID
	s, err := NewPersistentStarter(pool, guard{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Start(ctx, "governance", "start-scheduler-"+d.AttemptID, d)
	if err != nil {
		t.Fatal(err)
	}
	return RunCoordinate{TenantID: d.TenantID, EnvironmentRef: d.EnvironmentRef, RunID: r.RunID, Epoch: 1}, f
}

func newTestScheduler(t *testing.T, pool *pgxpool.Pool, f fixture, writer ResultWriter) *PersistentScheduler {
	t.Helper()
	s, err := NewPersistentScheduler(pool, f, writer)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func testSchedulerBranches(t *testing.T, ctx context.Context, pool *pgxpool.Pool, dsn string) {
	for _, tc := range []struct{ name, input, output, skipped string }{
		{"左", `{"use_left":true}`, `{"chosen":true}`, "right"},
		{"右", `{"use_left":false}`, `{"chosen":false}`, "left"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, tc.input)
			calls := 0
			writer := func(_ context.Context, got RunCoordinate, output json.RawMessage) (string, error) {
				calls++
				if got != run || string(output) != tc.output {
					t.Fatalf("写入错误运行或输出：%+v %s", got, output)
				}
				return schedulerResultRef, nil
			}
			s := newTestScheduler(t, pool, f, resultWriterFunc(writer))
			if ref, err := s.Execute(ctx, run, "scheduler"); err != nil || ref != schedulerResultRef {
				t.Fatalf("执行结果：%q %v", ref, err)
			}
			ref, err := s.Execute(ctx, run, "scheduler")
			if !errors.Is(err, ErrConflict) || ref != "" || calls != 1 {
				t.Fatalf("完成后不得重做：%q %v，成果调用 %d 次", ref, err, calls)
			}
			reader := openTestPool(t, ctx, dsn)
			defer reader.Close()
			verifyLeaseRows(t, ctx, reader, run, Succeeded, 13)
			verifySchedulerResult(t, ctx, reader, run, schedulerResultRef, 1, false)
			verifySchedulerBranch(t, ctx, reader, run, tc.skipped)
		})
	}
}

func verifySchedulerBranch(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, skipped string,
) {
	t.Helper()
	const query = `SELECT count(*),count(*) FILTER (WHERE state='SKIPPED' AND node_id=$4),
    count(*) FILTER (WHERE state='SUCCEEDED') FROM workflow_execution.node_execution
WHERE tenant_id=$1 AND environment_ref=$2 AND run_id=$3`
	var total, skippedCount, succeeded int
	err := pool.QueryRow(ctx, query, run.TenantID, run.EnvironmentRef, run.RunID, skipped).
		Scan(&total, &skippedCount, &succeeded)
	if err != nil || total != 5 || skippedCount != 1 || succeeded != 4 {
		t.Fatalf("分支事实：总数 %d，跳过 %d，成功 %d，错误 %v", total, skippedCount, succeeded, err)
	}
}

func testSchedulerRejects(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	for _, tc := range []struct {
		name, graph, manifest, input string
		mutate                       func(*fixture)
		want                         error
	}{
		{"版本漂移", branchGraph, `[]`, `{"use_left":true}`,
			func(f *fixture) { f.version.VersionID = "wrong" }, ErrSnapshot},
		{"定义摘要漂移", branchGraph, `[]`, `{"use_left":true}`,
			func(f *fixture) { f.version.Definition = json.RawMessage(`{}`) }, ErrSnapshot},
		{"清单摘要漂移", branchGraph, `[]`, `{"use_left":true}`,
			func(f *fixture) { f.version.Manifest = json.RawMessage(`[{}]`) }, ErrSnapshot},
		{"拒绝 MCP", orderGraph, orderManifest, `{"order_id":"1"}`, nil, ErrDefinition},
		{"拒绝错误输入类型", branchGraph, `[]`, `{"use_left":1}`, nil, ErrInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run, f := seedScheduler(t, ctx, pool, tc.graph, tc.manifest, tc.input)
			if tc.mutate != nil {
				tc.mutate(&f)
			}
			writer := func(context.Context, RunCoordinate, json.RawMessage) (string, error) {
				t.Fatal("计划无效时不能写成果")
				return "", nil
			}
			s := newTestScheduler(t, pool, f, resultWriterFunc(writer))
			if ref, err := s.Execute(ctx, run, "scheduler"); !errors.Is(err, tc.want) || ref != "" {
				t.Fatalf("错误分类不符：%q %v，期望 %v", ref, err, tc.want)
			}
			// 仅有受理、运行和失败三条事件，没有进入任何节点。
			verifyLeaseRows(t, ctx, pool, run, Failed, 3)
			verifySchedulerResult(t, ctx, pool, run, "", 0, false)
		})
	}
}

func testSchedulerResultFailures(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	for _, tc := range []struct {
		name  string
		fault string
		state State
		seq   int64
	}{
		{"成果响应丢失", "unknown", RecoveryRequired, 12},
		{"非法成果引用", "invalid", RecoveryRequired, 12},
		{"过期后拒绝成功", "expiry", Running, 11},
		{"第二条终态事件失败回滚成果", "collision", Running, 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":true}`)
			calls := 0
			writer := func(context.Context, RunCoordinate, json.RawMessage) (string, error) {
				calls++
				return schedulerResultFault(t, ctx, pool, run, tc.fault)
			}
			s := newTestScheduler(t, pool, f, resultWriterFunc(writer))
			if ref, err := s.Execute(ctx, run, "scheduler"); !errors.Is(err, ErrUnknown) || ref != "" {
				t.Fatalf("未知成果不得返回引用：%q %v", ref, err)
			}
			if tc.fault == "collision" {
				const remove = `DELETE FROM workflow_execution.run_event
WHERE run_id=$1 AND event_seq=13`
				if _, err := pool.Exec(ctx, remove, run.RunID); err != nil {
					t.Fatal(err)
				}
			}
			verifyLeaseRows(t, ctx, pool, run, tc.state, tc.seq)
			verifySchedulerResult(t, ctx, pool, run, "", 0, tc.state == Running)
			if _, err := s.Execute(ctx, run, "second"); !errors.Is(err, ErrConflict) || calls != 1 {
				t.Fatalf("未知时不得重做：%v，成果调用 %d 次", err, calls)
			}
			if tc.fault == "expiry" {
				v, err := s.leases.Expire(ctx, run)
				if err != nil || v.State != RecoveryRequired || v.Epoch != 1 {
					t.Fatalf("过期只进入原纪元待核对：%+v %v", v, err)
				}
			}
		})
	}
}

func schedulerResultFault(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, fault string,
) (string, error) {
	t.Helper()
	switch fault {
	case "unknown":
		return "", context.DeadlineExceeded
	case "invalid":
		return "", nil
	case "expiry":
		forceExpiry(t, ctx, pool, run)
	case "collision":
		// 在隔离库占用预期的成功事件序号，第一条成果事件也必须随事务回滚。
		const collide = `INSERT INTO workflow_execution.run_event
    (tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,occurred_at)
VALUES ($1,$2,$3,13,1,'RUN_STATE','QUEUED',now())`
		if _, err := pool.Exec(ctx, collide, run.TenantID, run.EnvironmentRef, run.RunID); err != nil {
			t.Fatal(err)
		}
	}
	return schedulerResultRef, nil
}

func verifySchedulerResult(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, ref string, events int, hasLease bool,
) {
	t.Helper()
	const query = `SELECT coalesce(r.result_ref::text,''), r.lease_owner_ref IS NOT NULL,
    (SELECT count(*) FROM workflow_execution.run_event e WHERE e.run_id=r.run_id AND e.kind='RESULT_AVAILABLE'),
    (SELECT coalesce(max(e.evidence_ref::text),'') FROM workflow_execution.run_event e
     WHERE e.run_id=r.run_id AND e.kind='RESULT_AVAILABLE' AND e.event_seq=r.event_seq-1)
FROM workflow_execution.workflow_run r WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3`
	var got, evidence string
	var count int
	var leased bool
	row := pool.QueryRow(ctx, query, run.TenantID, run.EnvironmentRef, run.RunID)
	err := row.Scan(&got, &leased, &count, &evidence)
	if err != nil || got != ref || evidence != ref || leased != hasLease || count != events {
		t.Fatalf("成果=%q 证据=%q 租约=%t 事件=%d；%v", got, evidence, leased, count, err)
	}
}
