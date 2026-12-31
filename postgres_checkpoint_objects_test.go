package workflowengine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"dashu-ai/workflow-engine/internal/application"
)

// 测试密钥只用于隔离库；实际部署不得将密钥存入源码或环境日志。
func checkpointTestKeys() map[string][]byte {
	return map[string][]byte{"key-1": bytes.Repeat([]byte{17}, 32), "key-2": bytes.Repeat([]byte{23}, 32)}
}

func testObjectStore(t *testing.T, pool *pgxpool.Pool, run RunCoordinate, active string,
	keys map[string][]byte) *PostgresCheckpointObjects {
	t.Helper()
	scope := QueueScope{TenantID: run.TenantID, EnvironmentRef: run.EnvironmentRef}
	s, err := NewPostgresCheckpointObjects(pool, scope, active, keys)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPostgresCheckpointObjects(t *testing.T) {
	dsn, objectDSN := os.Getenv("DASHU_WORKFLOW_TEST_DSN"), os.Getenv("DASHU_CHECKPOINT_OBJECT_TEST_DSN")
	runtimeDSN := os.Getenv("DASHU_WORKFLOW_RUNTIME_TEST_DSN")
	if dsn == "" || objectDSN == "" || runtimeDSN == "" {
		t.Skip("需要已迁移的隔离库、运行角色和独立对象角色")
	}
	ctx, stop := context.WithTimeout(context.Background(), 25*time.Second)
	defer stop()
	admin, objects := openTestPool(t, ctx, dsn), openTestPool(t, ctx, objectDSN)
	defer admin.Close()
	defer objects.Close()
	t.Run("不可变对象、并发、跨范围和密钥", func(t *testing.T) { testObjectBoundaries(t, ctx, admin, objects) })
	t.Run("对象角色不能更新删除或读运行库", func(t *testing.T) { testObjectRole(t, ctx, objects) })
	t.Run("暂停事务失败只留下孤立对象", func(t *testing.T) { testOrphanObject(t, ctx, admin, objects) })
	t.Run("独立 OS 进程恢复原检查点", func(t *testing.T) { testObjectProcessRestart(t, ctx, admin, objects) })
	t.Run("密钥不可用不消费恢复决定", func(t *testing.T) { testObjectResumeRejection(t, ctx, admin, objects) })
	t.Run("就绪探针核对对象角色权限", func(t *testing.T) {
		runtime := openTestPool(t, ctx, runtimeDSN)
		defer runtime.Close()
		testObjectReadiness(t, ctx, runtime, objects)
	})
}

func objectTestBody(t *testing.T, run RunCoordinate, id string, value string) json.RawMessage {
	t.Helper()
	body := application.LocalCheckpoint{Schema: application.LocalCheckpointSchema, ID: id, Run: run,
		Progress: localProgress{Next: 1, Pool: map[string]map[string]any{"start": {"value": value}},
			Reached: map[string]string{}}}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func testObjectBoundaries(t *testing.T, ctx context.Context, admin, objects *pgxpool.Pool) {
	run, _ := seedScheduler(t, ctx, admin, branchGraph, `[]`, `{"use_left":false}`)
	id, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	s := testObjectStore(t, objects, run, "key-1", checkpointTestKeys())
	raw := objectTestBody(t, run, id, "private-marker")
	// 多连接竞争同一个对象，所有成功调用都应读到同一个引用。
	results := make(chan error, 8)
	for range 8 {
		go func() {
			ref, err := s.PutCheckpoint(ctx, run, id, raw)
			if err == nil && ref != ("checkpoint-"+id) {
				err = ErrConflict
			}
			results <- err
		}()
	}
	for range 8 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	changed := objectTestBody(t, run, id, "changed")
	if _, err := s.PutCheckpoint(ctx, run, id, changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("同 ID 异参必须冲突：%v", err)
	}
	rotated := testObjectStore(t, objects, run, "key-2", checkpointTestKeys())
	got, err := rotated.ReadCheckpoint(ctx, run, id, ("checkpoint-" + id))
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("历史密钥读回失败：%v", err)
	}
	if _, err := rotated.PutCheckpoint(ctx, run, id, raw); err != nil {
		t.Fatalf("轮换后的同参重放应保留原对象：%v", err)
	}
	checkObjectReadRejections(t, ctx, admin, objects, s, run, id)
}

func checkObjectReadRejections(t *testing.T, ctx context.Context, admin, objects *pgxpool.Pool,
	s *PostgresCheckpointObjects, run RunCoordinate, id string) {
	t.Helper()
	ref := ("checkpoint-" + id)
	otherTenant, otherEnv, otherEpoch := run, run, run
	otherTenant.TenantID, otherEnv.EnvironmentRef, otherEpoch.Epoch = "other", "other", run.Epoch+1
	for _, tc := range []struct {
		name string
		run  RunCoordinate
		ref  string
	}{
		{"跨租户", otherTenant, ref},
		{"跨环境", otherEnv, ref},
		{"新纪元", otherEpoch, ref},
		{"错误引用", run, "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := s.ReadCheckpoint(ctx, tc.run, id, tc.ref); err == nil || got != nil {
				t.Fatal("越界对象读取未被拒绝")
			}
		})
	}
	noOldKey := testObjectStore(t, objects, run, "key-2", map[string][]byte{"key-2": checkpointTestKeys()["key-2"]})
	if _, err := noOldKey.ReadCheckpoint(ctx, run, id, ref); !errors.Is(err, ErrSnapshot) {
		t.Fatalf("缺少历史密钥时不得读取：%v", err)
	}
	var encrypted []byte
	const read = `SELECT ciphertext FROM workflow_checkpoint_objects.checkpoint_object WHERE checkpoint_id=$1`
	err := admin.QueryRow(ctx, read, id).Scan(&encrypted)
	if err != nil || bytes.Contains(encrypted, []byte("private-marker")) {
		t.Fatalf("不应持久化明文：%v", err)
	}
	const corrupt = `UPDATE workflow_checkpoint_objects.checkpoint_object SET ciphertext=set_byte(ciphertext,0,
    get_byte(ciphertext,0) # 1) WHERE checkpoint_id=$1`
	if _, err := admin.Exec(ctx, corrupt, id); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ReadCheckpoint(ctx, run, id, ref); got != nil || !errors.Is(err, ErrSnapshot) {
		t.Fatalf("认证标签损坏不得返回正文：%v", err)
	}
}

func testObjectRole(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	for _, stmt := range []string{
		`UPDATE workflow_checkpoint_objects.checkpoint_object SET nonce=nonce WHERE false`,
		`DELETE FROM workflow_checkpoint_objects.checkpoint_object WHERE false`,
		`SELECT run_id FROM workflow_execution.workflow_run WHERE false`,
	} {
		t.Run(stmt, func(t *testing.T) {
			_, err := pool.Exec(ctx, stmt)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
				t.Fatalf("数据库应拒绝越权：%v", err)
			}
		})
	}
}

func testOrphanObject(t *testing.T, ctx context.Context, admin, objects *pgxpool.Pool) {
	run, f := seedScheduler(t, ctx, admin, branchGraph, `[]`, `{"use_left":false}`)
	s := testObjectStore(t, objects, run, "key-1", checkpointTestKeys())
	p := testCheckpoints(t, admin, s)
	scheduler := testCheckpointScheduler(t, p, f, storeTestQueueResult, pauseOnNode("choose"))
	remove := injectCheckpointEventCollision(t, ctx, admin, run, 8)
	if _, err := scheduler.Execute(ctx, run, "orphan-test"); err == nil || errors.Is(err, ErrPaused) {
		t.Fatalf("元数据未提交不能报告成功暂停：%v", err)
	}
	remove()
	const query = `SELECT (SELECT count(*) FROM workflow_checkpoint_objects.checkpoint_object WHERE run_id=$1),
    (SELECT count(*) FROM workflow_execution.run_checkpoint WHERE run_id=$1)`
	var objectsCount, metadataCount int
	err := admin.QueryRow(ctx, query, run.RunID).Scan(&objectsCount, &metadataCount)
	if err != nil || objectsCount != 1 || metadataCount != 0 {
		t.Fatalf("孤立对象不能成为检查点：%d %d %v", objectsCount, metadataCount, err)
	}
	verifyLeaseRows(t, ctx, admin, run, Running, 6)
}

// 缺少历史密钥时元数据仍保持 WAITING；重新配置后可以使用原治理决定和原幂等键。
func testObjectResumeRejection(t *testing.T, ctx context.Context, admin, objects *pgxpool.Pool) {
	run, f := seedScheduler(t, ctx, admin, branchGraph, `[]`, `{"use_left":false}`)
	s := testObjectStore(t, objects, run, "key-1", checkpointTestKeys())
	p := testCheckpoints(t, admin, s)
	scheduler := testCheckpointScheduler(t, p, f, storeTestQueueResult, pauseOnNode("choose"))
	if _, err := scheduler.Execute(ctx, run, "key-check"); !errors.Is(err, ErrPaused) {
		t.Fatal(err)
	}
	req := waitingResumeRequest(t, ctx, admin, run)
	missing := map[string][]byte{"key-2": checkpointTestKeys()["key-2"]}
	unreadable := testObjectStore(t, objects, run, "key-2", missing)
	bad := testResumer(t, testCheckpoints(t, admin, unreadable))
	if receipt, err := bad.Resume(ctx, "governance", "same-key", req); err == nil || receipt.OperationID != "" {
		t.Fatalf("缺密钥不得受理恢复：%v", err)
	}
	verifyLeaseRows(t, ctx, admin, run, Waiting, 8)
	acceptResumeTest(t, ctx, testResumer(t, p), "same-key", req)
	run.Epoch = 2
	verifyLeaseRows(t, ctx, admin, run, Queued, 9)
}

func testObjectReadiness(t *testing.T, ctx context.Context, runtime, objects *pgxpool.Pool) {
	run, f := seedScheduler(t, ctx, runtime, branchGraph, `[]`, `{"use_left":false}`)
	principal := WorkloadPrincipal{CallerRef: "governance",
		TenantID: run.TenantID, EnvironmentRef: run.EnvironmentRef}
	for _, tc := range []struct {
		name         string
		pool         *pgxpool.Pool
		status, code int
	}{
		{"专用对象连接", objects, 200, 0},
		{"误用运行连接", runtime, 503, 503001},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testObjectStore(t, tc.pool, run, "key-1", checkpointTestKeys())
			service := testHTTPService(t, runtime, principal, f, s, nil)
			got := handlerCaller(t, ctx, service)("GET", "/readyz", "", "", nil)
			requireHTTP(t, got, tc.status, tc.code)
		})
	}
}

// 子进程从主库与对象库读取状态，不继承测试父进程的检查点对象或内存调度器。
func testObjectProcessRestart(t *testing.T, ctx context.Context, admin, _ *pgxpool.Pool) {
	run, _ := seedScheduler(t, ctx, admin, branchGraph, `[]`, `{"use_left":false}`)
	// 第一个进程提交暂停后退出，再由第二个进程读取持久状态；不共享 Go 堆或连接池。
	runCheckpointChild(t, ctx, ResumeRequest{Run: run})
	verifyLeaseRows(t, ctx, admin, run, Waiting, 8)
	req := waitingResumeRequest(t, ctx, admin, run)
	runCheckpointChild(t, ctx, req)
	run.Epoch = 2
	verifyLeaseRows(t, ctx, admin, run, Succeeded, 17)
	verifySchedulerBranch(t, ctx, admin, run, "left")
	verifySchedulerResult(t, ctx, admin, run, schedulerResultRef, 1, false)
}

func runCheckpointChild(t *testing.T, ctx context.Context, req ResumeRequest) {
	t.Helper()
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestCheckpointRestartChild$", "-test.v")
	cmd.Env = append(os.Environ(), "DASHU_CHECKPOINT_CHILD_REQUEST="+string(raw))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("子进程操作失败：%v %s", err, output)
	}
}

func TestCheckpointRestartChild(t *testing.T) {
	raw := os.Getenv("DASHU_CHECKPOINT_CHILD_REQUEST")
	if raw == "" {
		t.Skip("仅由跨进程测试启动")
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	var req ResumeRequest
	if err := json.Unmarshal([]byte(raw), &req); err != nil {
		t.Fatal(err)
	}
	admin := openTestPool(t, ctx, os.Getenv("DASHU_WORKFLOW_RUNTIME_TEST_DSN"))
	defer admin.Close()
	objectDB := openTestPool(t, ctx, os.Getenv("DASHU_CHECKPOINT_OBJECT_TEST_DSN"))
	defer objectDB.Close()
	const query = `SELECT workflow_id::text,version_id::text FROM workflow_execution.workflow_run
WHERE tenant_id=$1 AND environment_ref=$2 AND run_id=$3 AND execution_epoch=$4`
	var workflow, version string
	row := admin.QueryRow(ctx, query, req.Run.TenantID, req.Run.EnvironmentRef, req.Run.RunID, req.Run.Epoch)
	if err := row.Scan(&workflow, &version); err != nil {
		t.Fatal(err)
	}
	graph := strings.Replace(branchGraph, `"workflow_id":"orders"`, `"workflow_id":"`+workflow+`"`, 1)
	f, _ := newFixture(t, graph, `[]`, `{"use_left":false}`)
	f.version.WorkflowID, f.version.VersionID = workflow, version
	s := testObjectStore(t, objectDB, req.Run, "key-1", checkpointTestKeys())
	p := testCheckpoints(t, admin, s)
	if req.CheckpointID == "" {
		scheduler := testCheckpointScheduler(t, p, f, storeTestQueueResult, pauseOnNode("choose"))
		if _, err := scheduler.Execute(ctx, req.Run, "first-process"); !errors.Is(err, ErrPaused) {
			t.Fatalf("原进程未提交暂停：%v", err)
		}
		return
	}
	acceptResumeTest(t, ctx, testResumer(t, p), "child-restart", req)
	req.Run.Epoch++
	scheduler := testCheckpointScheduler(t, p, f, storeTestQueueResult, nil)
	claimResumeFromQueue(t, ctx, admin, req.Run, f, scheduler)
}
