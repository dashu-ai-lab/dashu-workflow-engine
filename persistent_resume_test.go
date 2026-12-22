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
)

type pauseOnNode string

func (p pauseOnNode) PauseAfter(_ context.Context, _ RunCoordinate, node string) (bool, error) {
	return string(p) == node, nil
}

type resumeGuardFunc func(context.Context, string, ResumeRequest) error

func (f resumeGuardFunc) AuthorizeResume(ctx context.Context, caller string, req ResumeRequest) error {
	return f(ctx, caller, req)
}

type checkpointObjectKey struct {
	run RunCoordinate
	id  string
}

// memoryCheckpointObjects 是测试替身，仅模拟受控对象按坐标隔离及跨调度器共享，不模拟跨停机持久性。
type memoryCheckpointObjects struct {
	mu      sync.Mutex
	objects map[checkpointObjectKey]json.RawMessage
	corrupt bool
}

func (m *memoryCheckpointObjects) PutCheckpoint(
	_ context.Context, run RunCoordinate, id string, raw json.RawMessage,
) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.objects == nil {
		m.objects = make(map[checkpointObjectKey]json.RawMessage)
	}
	key := checkpointObjectKey{run: run, id: id}
	if existing, ok := m.objects[key]; ok && string(existing) != string(raw) {
		return "", ErrConflict
	}
	m.objects[key] = append(json.RawMessage(nil), raw...)
	return "state-" + id, nil
}

func (m *memoryCheckpointObjects) ReadCheckpoint(
	_ context.Context, run RunCoordinate, id, ref string,
) (json.RawMessage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.corrupt {
		return json.RawMessage(`{}`), nil
	}
	raw, ok := m.objects[checkpointObjectKey{run: run, id: id}]
	if !ok || ref != "state-"+id {
		return nil, ErrSnapshot
	}
	return append(json.RawMessage(nil), raw...), nil
}

func (m *memoryCheckpointObjects) setCorrupt(corrupt bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.corrupt = corrupt
}

func TestPersistentCheckpointResumePostgres(t *testing.T) {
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
		{"两次暂停跨连接恢复且不重跑前缀", testResumeAcrossConnections},
		{"检查点污染前后均拒绝执行", testResumeSnapshotMismatch},
		{"变量保持精度并拒绝变更输入", testResumeBoundVariables},
		{"跨运行、截止与待核对恢复均被拒绝", testResumeWrongBoundary},
		{"取消与恢复竞争仅一方生效", testResumeCancelRace},
		{"暂停事件失败回滚元数据和租约", testCheckpointPauseRollback},
		{"恢复事件失败不消费治理决定或原键", testResumeRollback},
		{"安全暂停截止并保留检查点", testWaitingDeadline},
		{"不明确的暂停事实只进入待核对", testWaitingDeadlineUnknown},
		{"截止事件冲突回滚且跳过锁定行", testWaitingDeadlineRollback},
		{"截止与取消竞争只有一个终态", testWaitingDeadlineCancelRace},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, ctx, pool, dsn) })
	}
}

func testResumeAcrossConnections(t *testing.T, ctx context.Context, pool *pgxpool.Pool, dsn string) {
	run, f, objects, req := seedWaitingCheckpoint(t, ctx, pool)
	verifyLeaseRows(t, ctx, pool, run, Waiting, 8)
	verifySchedulerResult(t, ctx, pool, run, "", 0, false)
	other := openTestPool(t, ctx, dsn)
	defer other.Close()
	p := testCheckpoints(t, other, objects)
	resumer := testResumer(t, p)
	accepted := raceResume(t, ctx, resumer, req)
	if replay, err := resumer.Resume(ctx, "governance", "resume-first", req); err != nil || replay != accepted {
		t.Fatalf("不应重派已提交的命令：%+v %v", replay, err)
	}
	run.Epoch = 2
	s := testCheckpointScheduler(t, p, f, storeTestQueueResult, pauseOnNode("right"))
	claimResumeFromQueue(t, ctx, other, run, f, s)
	verifyLeaseRows(t, ctx, other, run, Waiting, 15)
	second := waitingResumeRequest(t, ctx, other, run)
	if second.CheckpointID == req.CheckpointID {
		t.Fatal("第二次暂停没有生成独立检查点")
	}
	verifyResumeReplayRules(t, ctx, resumer, req, second)
	second.DecisionRef = "approve-second"
	acceptResumeTest(t, ctx, resumer, "resume-second", second)
	run.Epoch = 3
	writer := func(_ context.Context, got RunCoordinate, output json.RawMessage) (string, error) {
		if got != run || string(output) != `{"chosen":false}` {
			t.Fatalf("恢复结果或运行坐标不符：%s %+v", output, got)
		}
		return schedulerResultRef, nil
	}
	s = testCheckpointScheduler(t, p, f, writer, nil)
	if ref, err := s.Execute(ctx, run, "after-second"); err != nil || ref != schedulerResultRef {
		t.Fatalf("第二次恢复未完成：%q %v", ref, err)
	}
	verifyLeaseRows(t, ctx, other, run, Succeeded, 21)
	verifySchedulerBranch(t, ctx, other, run, "left")
	verifyResumeEpochs(t, ctx, other, run)
}

func claimResumeFromQueue(
	t *testing.T, ctx context.Context, other *pgxpool.Pool, run RunCoordinate, f fixture, s *PersistentScheduler,
) {
	t.Helper()
	plain := makeTestQueue(t, other, run, f, "no-checkpoint-support", storeTestQueueResult)
	assertQueueNext(t, ctx, plain, RunCoordinate{})
	if _, err := plain.scheduler.Execute(ctx, run, "no-checkpoint-support"); !errors.Is(err, ErrSnapshot) {
		t.Fatalf("没有检查点端口的实例不应占用新纪元：%v", err)
	}
	verifyLeaseRows(t, ctx, other, run, Queued, 9)
	scope := QueueScope{TenantID: run.TenantID, EnvironmentRef: run.EnvironmentRef}
	queue, err := NewPersistentQueue(s, scope, "resume-support", 30*time.Second, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	assertQueueNext(t, ctx, queue, run)
}

func raceResume(t *testing.T, ctx context.Context, resumer *PersistentResumer, req ResumeRequest) CommandReceipt {
	t.Helper()
	type answer struct {
		receipt CommandReceipt
		err     error
	}
	const competitors = 6
	result, begin := make(chan answer, competitors), make(chan struct{})
	for range competitors {
		go func() {
			<-begin
			r, err := resumer.Resume(ctx, "governance", "resume-first", req)
			result <- answer{r, err}
		}()
	}
	close(begin)
	winner := <-result
	if winner.err != nil || winner.receipt.OperationID == "" || winner.receipt.HTTPStatus != 202 {
		t.Fatalf("并发恢复应该受理：%+v %v", winner.receipt, winner.err)
	}
	for range competitors - 1 {
		got := <-result
		if got.err != nil || got.receipt != winner.receipt {
			t.Fatalf("恢复重放应返回同一原回执：%+v %v", got.receipt, got.err)
		}
	}
	return winner.receipt
}

func verifyResumeReplayRules(t *testing.T, ctx context.Context, resumer *PersistentResumer, old, next ResumeRequest) {
	t.Helper()
	old.Run.Epoch = next.Run.Epoch
	for _, tc := range []struct {
		name string
		req  ResumeRequest
		key  string
		want error
	}{
		{"旧检查点", old, "obsolete-point", ErrConflict},
		{"再次消费治理决定", next, "reused-decision", ErrConflict},
		{"同键异参", next, "resume-first", ErrIdempotency},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := resumer.Resume(ctx, "governance", tc.key, tc.req); !errors.Is(err, tc.want) {
				t.Fatalf("期望 %v，实得 %v", tc.want, err)
			}
		})
	}
}

func verifyResumeEpochs(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate) {
	t.Helper()
	const query = `SELECT count(*) FILTER (WHERE execution_epoch=1 AND node_id IN ('start','choose')),
    count(*) FILTER (WHERE execution_epoch=2 AND node_id IN ('left','right')),
    count(*) FILTER (WHERE execution_epoch=3 AND node_id='end')
FROM workflow_execution.node_execution WHERE run_id=$1`
	var first, second, third int
	err := pool.QueryRow(ctx, query, run.RunID).Scan(&first, &second, &third)
	if err != nil || first != 2 || second != 2 || third != 1 {
		t.Fatalf("前缀被重复执行或节点归属纪元不符：%d %d %d %v", first, second, third, err)
	}
}

func testResumeSnapshotMismatch(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, f, objects, req := seedWaitingCheckpoint(t, ctx, pool)
	p := testCheckpoints(t, pool, objects)
	resumer := testResumer(t, p)
	objects.setCorrupt(true)
	if _, err := resumer.Resume(ctx, "governance", "snapshot", req); !errors.Is(err, ErrSnapshot) {
		t.Fatalf("摘要不匹配不应消耗原键：%v", err)
	}
	verifyLeaseRows(t, ctx, pool, run, Waiting, 8)
	objects.setCorrupt(false)
	accepted := acceptResumeTest(t, ctx, resumer, "snapshot", req)
	objects.setCorrupt(true)
	if replay, err := resumer.Resume(ctx, "governance", "snapshot", req); err != nil || replay != accepted {
		t.Fatalf("对象临时损坏不改变已提交的回执：%+v %v", replay, err)
	}
	run.Epoch++
	s := testCheckpointScheduler(t, p, f, storeTestQueueResult, nil)
	if ref, err := s.Execute(ctx, run, "bad-state"); ref != "" || !errors.Is(err, ErrSnapshot) {
		t.Fatalf("不能使用污染快照，也不能从首节点重跑：%q %v", ref, err)
	}
	verifyLeaseRows(t, ctx, pool, run, RecoveryRequired, 11)
	verifySchedulerResult(t, ctx, pool, run, "", 0, false)
}

const resumeNumericGraph = `{
 "schema_version":"1.0","workflow_id":"orders","policy":{},
 "inputs":{"n":{"type":"integer","required":true}},"outputs":{"out":{"type":"integer","required":true}},
 "nodes":[{"id":"start","type":"start","node_version":"1"},
 {"id":"copy","type":"assign","node_version":"1","outputs":{"value":{"var":["start","n"]}}},
 {"id":"end","type":"end","node_version":"1","outputs":{"out":{"var":["copy","value"]}}}],
 "edges":[{"source":"start","target":"copy"},{"source":"copy","target":"end"}]}`

func testResumeBoundVariables(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	for _, tc := range []struct {
		name   string
		mutate bool
		state  State
		seq    int64
	}{
		{"保留超过双精度精确范围的整数", false, Succeeded, 14},
		{"相同输入引用的内容漂移", true, RecoveryRequired, 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run, f := seedScheduler(t, ctx, pool, resumeNumericGraph, `[]`, `{"n":9007199254740993}`)
			p := testCheckpoints(t, pool, &memoryCheckpointObjects{})
			calls := 0
			writer := func(_ context.Context, _ RunCoordinate, raw json.RawMessage) (string, error) {
				calls++
				if tc.mutate || string(raw) != `{"out":9007199254740993}` {
					t.Fatalf("待查证运行不应写成果或输出变量精度有误：%s", raw)
				}
				return schedulerResultRef, nil
			}
			s := testCheckpointScheduler(t, p, f, writer, pauseOnNode("copy"))
			if _, err := s.Execute(ctx, run, "capture-variable"); !errors.Is(err, ErrPaused) {
				t.Fatalf("未暂停：%v", err)
			}
			req := waitingResumeRequest(t, ctx, pool, run)
			acceptResumeTest(t, ctx, testResumer(t, p), "variable-resume", req)
			run.Epoch++
			if tc.mutate {
				f.input = json.RawMessage(`{"n":9007199254740992}`)
			}
			s = testCheckpointScheduler(t, p, f, writer, nil)
			_, err := s.Execute(ctx, run, "continue-variable")
			driftHandled := tc.mutate && errors.Is(err, ErrSnapshot) && calls == 0
			resultWritten := !tc.mutate && err == nil && calls == 1
			if !driftHandled && !resultWritten {
				t.Fatalf("恢复或输入漂移处理不符：%v，写入 %d 次", err, calls)
			}
			verifyLeaseRows(t, ctx, pool, run, tc.state, tc.seq)
		})
	}
}

func testResumeWrongBoundary(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, _, objects, req := seedWaitingCheckpoint(t, ctx, pool)
	other, _, _, _ := seedWaitingCheckpoint(t, ctx, pool)
	foreign := req
	foreign.Run = other
	resumer := testResumer(t, testCheckpoints(t, pool, objects))
	if _, err := resumer.Resume(ctx, "governance", "cross-run", foreign); !errors.Is(err, ErrConflict) {
		t.Fatalf("检查点不能跨运行恢复：%v", err)
	}
	const age = `UPDATE workflow_execution.workflow_run SET created_at=clock_timestamp()-interval '1 minute',
    deadline_at=clock_timestamp()-interval '1 second' WHERE run_id=$1`
	if _, err := pool.Exec(ctx, age, run.RunID); err != nil {
		t.Fatal(err)
	}
	if _, err := resumer.Resume(ctx, "governance", "expired", req); !errors.Is(err, ErrConflict) {
		t.Fatalf("截止后不能恢复：%v", err)
	}
	const uncertain = `UPDATE workflow_execution.workflow_run SET state='RECOVERY_REQUIRED',
    deadline_at=clock_timestamp()+interval '1 minute' WHERE run_id=$1`
	if _, err := pool.Exec(ctx, uncertain, run.RunID); err != nil {
		t.Fatal(err)
	}
	if _, err := resumer.Resume(ctx, "governance", "unchecked", req); !errors.Is(err, ErrConflict) {
		t.Fatalf("待核对不等于获准恢复：%v", err)
	}
}

// 真实数据库时间截止后仍保留原纪元、原检查点和已完成节点，不消费恢复决定。
func testWaitingDeadline(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, f, objects, req := seedWaitingCheckpoint(t, ctx, pool)
	q := makeTestQueue(t, pool, run, f, "waiting-deadline", storeTestQueueResult)
	if got, err := q.ExpireWaitingNext(ctx); err != nil || got.RunID != "" {
		t.Fatalf("未截止不能收口：%+v %v", got, err)
	}
	ageWaitingRun(t, ctx, pool, run)
	if got, err := q.ExpireWaitingNext(ctx); err != nil || got != run {
		t.Fatalf("没有在原纪元收口：%+v %v", got, err)
	}
	verifyLeaseRows(t, ctx, pool, run, Failed, 9)
	const query = `SELECT r.failure_code,e.failure_code,c.checkpoint_id::text
FROM workflow_execution.workflow_run r JOIN workflow_execution.run_event e
ON e.run_id=r.run_id AND e.event_seq=r.event_seq
JOIN workflow_execution.run_checkpoint c ON c.run_id=r.run_id WHERE r.run_id=$1`
	var code, eventCode int
	var checkpoint string
	err := pool.QueryRow(ctx, query, run.RunID).Scan(&code, &eventCode, &checkpoint)
	if err != nil || code != WaitingDeadlineFailureCode || eventCode != code || checkpoint != req.CheckpointID {
		t.Fatalf("截止证据不一致：%d %d %s %v", code, eventCode, checkpoint, err)
	}
	resumer := testResumer(t, testCheckpoints(t, pool, objects))
	if _, err := resumer.Resume(ctx, "governance", "expired-waiting", req); !errors.Is(err, ErrConflict) {
		t.Fatalf("截止终态不得恢复：%v", err)
	}
	if got, err := q.ExpireWaitingNext(ctx); err != nil || got.RunID != "" {
		t.Fatalf("不能重复收口：%+v %v", got, err)
	}
}

func testWaitingDeadlineUnknown(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, f, _, _ := seedWaitingCheckpoint(t, ctx, pool)
	ageWaitingRun(t, ctx, pool, run)
	const mark = `UPDATE workflow_execution.workflow_run SET result_write_started=true WHERE run_id=$1`
	if _, err := pool.Exec(ctx, mark, run.RunID); err != nil {
		t.Fatal(err)
	}
	q := makeTestQueue(t, pool, run, f, "waiting-unknown", storeTestQueueResult)
	if got, err := q.ExpireWaitingNext(ctx); err != nil || got != run {
		t.Fatalf("未知事实收口失败：%+v %v", got, err)
	}
	verifyLeaseRows(t, ctx, pool, run, RecoveryRequired, 9)
	verifySchedulerResult(t, ctx, pool, run, "", 0, false)
}

func testWaitingDeadlineRollback(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, f, _, _ := seedWaitingCheckpoint(t, ctx, pool)
	ageWaitingRun(t, ctx, pool, run)
	q := makeTestQueue(t, pool, run, f, "waiting-rollback", storeTestQueueResult)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	const lock = `SELECT run_id FROM workflow_execution.workflow_run WHERE run_id=$1 FOR UPDATE`
	if _, err := tx.Exec(ctx, lock, run.RunID); err != nil {
		t.Fatal(err)
	}
	if got, err := q.ExpireWaitingNext(ctx); err != nil || got.RunID != "" {
		t.Fatalf("应跳过其他事务的父行锁：%+v %v", got, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	remove := injectCheckpointEventCollision(t, ctx, pool, run, 9)
	if got, err := q.ExpireWaitingNext(ctx); err == nil || got.RunID != "" {
		t.Fatalf("事件冲突不得报告已收口：%+v %v", got, err)
	}
	remove()
	verifyLeaseRows(t, ctx, pool, run, Waiting, 8)
	if got, err := q.ExpireWaitingNext(ctx); err != nil || got != run {
		t.Fatalf("回滚后应可重新扫描：%+v %v", got, err)
	}
	verifyLeaseRows(t, ctx, pool, run, Failed, 9)
}

func testWaitingDeadlineCancelRace(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, f, _, _ := seedWaitingCheckpoint(t, ctx, pool)
	ageWaitingRun(t, ctx, pool, run)
	q := makeTestQueue(t, pool, run, f, "waiting-race", storeTestQueueResult)
	c := newTestCanceller(t, pool, nil)
	start, scanned := make(chan struct{}), make(chan error, 1)
	go func() {
		<-start
		_, err := q.ExpireWaitingNext(ctx)
		scanned <- err
	}()
	close(start)
	_, cancelErr := c.Cancel(ctx, "governance", "waiting-race", CancelRequest{Run: run, DecisionRef: "cancel"})
	if err := <-scanned; err != nil {
		t.Fatal(err)
	}
	if cancelErr == nil {
		verifyLeaseRows(t, ctx, pool, run, Cancelled, 10)
	} else if errors.Is(cancelErr, ErrConflict) {
		verifyLeaseRows(t, ctx, pool, run, Failed, 9)
	} else {
		t.Fatal(cancelErr)
	}
	if got, err := q.ExpireWaitingNext(ctx); err != nil || got.RunID != "" {
		t.Fatalf("终态不应再被截止扫描：%+v %v", got, err)
	}
}

func ageWaitingRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate) {
	t.Helper()
	const age = `UPDATE workflow_execution.workflow_run SET created_at=clock_timestamp()-interval '1 minute',
    deadline_at=clock_timestamp()-interval '1 second' WHERE run_id=$1`
	if _, err := pool.Exec(ctx, age, run.RunID); err != nil {
		t.Fatal(err)
	}
}

func testResumeCancelRace(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, _, objects, req := seedWaitingCheckpoint(t, ctx, pool)
	resumer := testResumer(t, testCheckpoints(t, pool, objects))
	c := newTestCanceller(t, pool, nil)
	start, resumed := make(chan struct{}), make(chan error, 1)
	go func() {
		<-start
		_, err := resumer.Resume(ctx, "governance", "race", req)
		resumed <- err
	}()
	close(start)
	_, cancelErr := c.Cancel(ctx, "governance", "race", CancelRequest{Run: run, DecisionRef: "cancel-race"})
	resumeErr := <-resumed
	if cancelErr == nil && errors.Is(resumeErr, ErrConflict) {
		verifyLeaseRows(t, ctx, pool, run, Cancelled, 10)
	} else if resumeErr == nil && errors.Is(cancelErr, ErrConflict) {
		verifyLeaseRows(t, ctx, pool, run, Queued, 9)
	} else {
		t.Fatalf("取消、恢复必须只允许一方：取消 %v，恢复 %v", cancelErr, resumeErr)
	}
}

func testCheckpointPauseRollback(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":false}`)
	s := testCheckpointScheduler(t, testCheckpoints(t, pool, &memoryCheckpointObjects{}), f,
		storeTestQueueResult, pauseOnNode("choose"))
	remove := injectCheckpointEventCollision(t, ctx, pool, run, 8)
	if _, err := s.Execute(ctx, run, "pause-rollback"); err == nil || errors.Is(err, ErrPaused) {
		t.Fatalf("暂停事件未成功提交时不得返回暂停：%v", err)
	}
	remove()
	verifyLeaseRows(t, ctx, pool, run, Running, 6)
	var count int
	const query = `SELECT count(*) FROM workflow_execution.run_checkpoint WHERE run_id=$1`
	if err := pool.QueryRow(ctx, query, run.RunID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("回滚不应留下可恢复的检查点：%d %v", count, err)
	}
}

func testResumeRollback(t *testing.T, ctx context.Context, pool *pgxpool.Pool, _ string) {
	run, _, objects, req := seedWaitingCheckpoint(t, ctx, pool)
	resumer := testResumer(t, testCheckpoints(t, pool, objects))
	remove := injectCheckpointEventCollision(t, ctx, pool, run, 9)
	if receipt, err := resumer.Resume(ctx, "governance", "retry", req); err == nil || receipt.OperationID != "" {
		t.Fatalf("恢复事件失败不得交付回执：%+v %v", receipt, err)
	}
	remove()
	verifyLeaseRows(t, ctx, pool, run, Waiting, 8)
	acceptResumeTest(t, ctx, resumer, "retry", req)
	verifyLeaseRows(t, ctx, pool, run, Queued, 9)
}

func injectCheckpointEventCollision(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate, seq int64,
) func() {
	t.Helper()
	const insert = `INSERT INTO workflow_execution.run_event
    (tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,occurred_at)
VALUES ($1,$2,$3,$4,1,'RUN_STATE','QUEUED',now())`
	if _, err := pool.Exec(ctx, insert, run.TenantID, run.EnvironmentRef, run.RunID, seq); err != nil {
		t.Fatal(err)
	}
	return func() {
		const remove = `DELETE FROM workflow_execution.run_event WHERE run_id=$1 AND event_seq=$2`
		if _, err := pool.Exec(ctx, remove, run.RunID, seq); err != nil {
			t.Fatal(err)
		}
	}
}

func seedWaitingCheckpoint(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool,
) (RunCoordinate, fixture, *memoryCheckpointObjects, ResumeRequest) {
	t.Helper()
	run, f := seedScheduler(t, ctx, pool, branchGraph, `[]`, `{"use_left":false}`)
	objects := &memoryCheckpointObjects{}
	p := testCheckpoints(t, pool, objects)
	s := testCheckpointScheduler(t, p, f, storeTestQueueResult, pauseOnNode("choose"))
	if ref, err := s.Execute(ctx, run, "initial"); ref != "" || !errors.Is(err, ErrPaused) {
		t.Fatalf("未形成持久暂停：%q %v", ref, err)
	}
	return run, f, objects, waitingResumeRequest(t, ctx, pool, run)
}

func waitingResumeRequest(t *testing.T, ctx context.Context, pool *pgxpool.Pool, run RunCoordinate) ResumeRequest {
	t.Helper()
	const query = `SELECT checkpoint_id::text FROM workflow_execution.run_checkpoint
WHERE run_id=$1 AND execution_epoch=$2 ORDER BY checkpoint_seq DESC LIMIT 1`
	req := ResumeRequest{Run: run, DecisionRef: "approve-first"}
	if err := pool.QueryRow(ctx, query, run.RunID, run.Epoch).Scan(&req.CheckpointID); err != nil {
		t.Fatal(err)
	}
	return req
}

func testCheckpoints(t *testing.T, pool *pgxpool.Pool, objects CheckpointObjects) *PersistentCheckpoints {
	t.Helper()
	p, err := NewPersistentCheckpoints(pool, objects)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func testCheckpointScheduler(
	t *testing.T, p *PersistentCheckpoints, f fixture, writer resultWriterFunc, policy LocalPausePolicy,
) *PersistentScheduler {
	t.Helper()
	s, err := NewCheckpointScheduler(p, f, writer, policy)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func testResumer(t *testing.T, p *PersistentCheckpoints) *PersistentResumer {
	t.Helper()
	guard := resumeGuardFunc(func(context.Context, string, ResumeRequest) error { return nil })
	s, err := NewPersistentResumer(p, guard)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func acceptResumeTest(
	t *testing.T, ctx context.Context, resumer *PersistentResumer, key string, req ResumeRequest,
) CommandReceipt {
	t.Helper()
	r, err := resumer.Resume(ctx, "governance", key, req)
	if err != nil || r.HTTPStatus != 202 || r.OperationID == "" || r.RunID != req.Run.RunID || r.Kind != "RESUME" {
		t.Fatalf("恢复回执：%+v %v", r, err)
	}
	return r
}
