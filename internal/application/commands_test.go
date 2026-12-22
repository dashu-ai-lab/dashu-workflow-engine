package application

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// commandPorts 记录应用端调用时序；行锁和提交用 PostgreSQL 回归另行证明。
type commandPorts struct {
	calls     []string
	denied    error
	key       CommandKey
	deadline  time.Time
	foundAt   int
	lookups   int
	lookupErr error
	checkErr  error
	proof     CommittedResultProof
}

func (p *commandPorts) note(call string) { p.calls = append(p.calls, call) }

func (p *commandPorts) AuthorizeDispatch(_ context.Context, d Dispatch) error {
	p.note("authorize:" + d.GrantRef)
	p.deadline = d.Deadline
	return p.denied
}

func (p *commandPorts) AcceptStart(_ context.Context, key CommandKey, _ Dispatch) (StartReceipt, error) {
	p.note("accept")
	p.key = key
	return StartReceipt{OperationID: "original"}, nil
}

func (p *commandPorts) AuthorizeCancel(_ context.Context, _ string, req CancelRequest) error {
	p.note("authorize:" + req.Run.RunID)
	return p.denied
}

func (p *commandPorts) AcceptCancel(_ context.Context, key CommandKey, _ CancelRequest) (CommandReceipt, error) {
	p.note("accept")
	p.key = key
	return CommandReceipt{OperationID: "original"}, nil
}

func (p *commandPorts) AuthorizeResume(context.Context, string, ResumeRequest) error {
	p.note("authorize")
	return p.denied
}

func (p *commandPorts) find() (CommandReceipt, bool, error) {
	p.note("lookup")
	p.lookups++
	if p.lookupErr != nil {
		return CommandReceipt{}, false, p.lookupErr
	}
	if p.lookups == p.foundAt {
		return CommandReceipt{OperationID: "original"}, true, nil
	}
	return CommandReceipt{}, false, nil
}

func (p *commandPorts) FindResumeReceipt(context.Context, CommandKey, RunCoordinate) (CommandReceipt, bool, error) {
	return p.find()
}

func (p *commandPorts) CheckResumeSnapshot(context.Context, ResumeRequest) (CheckedCheckpoint, error) {
	p.note("check")
	return CheckedCheckpoint{ID: "checked"}, p.checkErr
}

func (p *commandPorts) AcceptResume(
	_ context.Context, _ CommandKey, _ ResumeRequest, checked CheckedCheckpoint,
) (CommandReceipt, error) {
	p.note("accept:" + checked.ID)
	return CommandReceipt{OperationID: "new"}, nil
}

func (p *commandPorts) AuthorizeResultReconciliation(context.Context, string, ResultReconciliationRequest) error {
	p.note("authorize")
	return p.denied
}

func (p *commandPorts) FindResultReceipt(context.Context, CommandKey, RunCoordinate) (CommandReceipt, bool, error) {
	return p.find()
}

func (p *commandPorts) ReadCommittedResult(context.Context, RunCoordinate, string) (CommittedResultProof, error) {
	p.note("check")
	return p.proof, p.checkErr
}

func (p *commandPorts) AcceptResultReconciliation(
	_ context.Context, _ CommandKey, req ResultReconciliationRequest,
) (CommandReceipt, error) {
	p.note("accept:" + req.Expected.ProofRef)
	return CommandReceipt{OperationID: "new"}, nil
}

// 驱动解析不是此单元测试的职责，仅验证规范化结果先进入鉴权和请求摘要。
func testCommandUUID(value string) (string, bool) { return strings.ToLower(value), value != "" }

func testCommandRun() RunCoordinate {
	return RunCoordinate{TenantID: "tenant", EnvironmentRef: "dev", RunID: "RUN", Epoch: 2}
}

func TestStartAndCancelAuthorization(t *testing.T) {
	ctx := context.Background()
	digest := "sha256:" + strings.Repeat("a", 64)
	d := Dispatch{TenantID: "tenant", EnvironmentRef: "dev", TaskID: "task", AttemptID: "attempt",
		InputRef: "input", Purpose: "DEBUG", Deadline: time.Unix(30, 123456789),
		Binding: Binding{WorkflowID: "flow", VersionID: "version",
			DefinitionDigest: digest, ManifestDigest: digest}}
	for _, tc := range []struct {
		name   string
		denied error
		want   []string
	}{
		{"验权后受理", nil, []string{"authorize:RUN-GRANT", "accept"}},
		{"撤权不进入持久端", ErrPermission, []string{"authorize:RUN-GRANT"}},
	} {
		t.Run("启动/"+tc.name, func(t *testing.T) {
			p := &commandPorts{denied: tc.denied}
			request := d
			request.GrantRef = "RUN-GRANT"
			_, err := Start(ctx, "caller", "key", request, testCommandUUID, p, p)
			if !errors.Is(err, tc.denied) {
				t.Fatalf("启动错误：%v", err)
			}
			if !slices.Equal(p.calls, tc.want) || p.deadline.Nanosecond() != 123456000 {
				t.Fatalf("启动时序或时间精度不符：%v, %v", p.calls, p.deadline)
			}
			if tc.denied == nil {
				other := &commandPorts{}
				request.GrantRef = "ROTATED"
				_, err := Start(ctx, "caller", "key", request, testCommandUUID, other, other)
				if err != nil || p.key.Digest == "" || p.key != other.key {
					t.Fatalf("刷新授权引用不应改变命令摘要：%v", err)
				}
			}
		})
		t.Run("取消/"+tc.name, func(t *testing.T) {
			p := &commandPorts{denied: tc.denied}
			req := CancelRequest{Run: testCommandRun(), DecisionRef: "decision"}
			_, err := Cancel(ctx, "caller", "key", req, testCommandUUID, p, p)
			if !errors.Is(err, tc.denied) {
				t.Fatalf("取消错误：%v", err)
			}
			want := slices.Clone(tc.want)
			want[0] = "authorize:run"
			if !slices.Equal(p.calls, want) {
				t.Fatalf("取消时序 = %v，预期 %v", p.calls, want)
			}
		})
	}
}

func TestRecoveryCommandsDoNotBypassAuthority(t *testing.T) {
	for _, cmd := range []struct {
		name string
		run  func(*commandPorts) (CommandReceipt, error)
	}{
		{"恢复", func(p *commandPorts) (CommandReceipt, error) {
			req := ResumeRequest{Run: testCommandRun(), CheckpointID: "checkpoint", DecisionRef: "decision"}
			return Resume(context.Background(), "caller", "key", req, testCommandUUID, p, p)
		}},
		{"成果对账", func(p *commandPorts) (CommandReceipt, error) {
			run := testCommandRun()
			run.RunID = "run"
			proof := CommittedResultProof{Run: run, OutputDigest: "sha256:" + strings.Repeat("a", 64),
				ResultRef: "result", ProofRef: "checked"}
			p.proof = proof
			req := ResultReconciliationRequest{Expected: proof, DecisionRef: "decision"}
			return ReconcileResult(context.Background(), "caller", "key", req, testCommandUUID, p, p, p)
		}},
	} {
		for _, tc := range []struct {
			name  string
			ports commandPorts
			calls []string
			op    string
			want  error
		}{
			{"重放撤权", commandPorts{denied: ErrPermission, foundAt: 1},
				[]string{"authorize"}, "", ErrPermission},
			{"异参不是无回执", commandPorts{lookupErr: ErrIdempotency},
				[]string{"authorize", "lookup"}, "", ErrIdempotency},
			{"同键重放不读证据", commandPorts{foundAt: 1},
				[]string{"authorize", "lookup"}, "original", nil},
			{"证据失败时返回并发赢家", commandPorts{foundAt: 2, checkErr: ErrSnapshot},
				[]string{"authorize", "lookup", "check", "lookup"}, "original", nil},
			{"新命令证据先于持久事务", commandPorts{},
				[]string{"authorize", "lookup", "check", "accept:checked"}, "new", nil},
		} {
			t.Run(cmd.name+"/"+tc.name, func(t *testing.T) {
				p := tc.ports
				receipt, err := cmd.run(&p)
				if !errors.Is(err, tc.want) || receipt.OperationID != tc.op {
					t.Fatalf("操作/错误 %q/%v，预期 %q/%v",
						receipt.OperationID, err, tc.op, tc.want)
				}
				if !slices.Equal(p.calls, tc.calls) {
					t.Fatalf("实际时序：%v，预期：%v", p.calls, tc.calls)
				}
			})
		}
	}
}

// 未实现的列表端口会在误调用时使测试失败；被拒绝时只许可定位运行或回执。
type deniedQueryStore struct{ RunQueryStore }

func (deniedQueryStore) ReadRun(_ context.Context, _ QueryScope, id string) (RunProjection, error) {
	return RunProjection{RunID: id, TaskID: "real-task", AttemptID: "real-attempt"}, nil
}

func (deniedQueryStore) ReadOperation(_ context.Context, _ QueryScope, id string) (CommandReceipt, error) {
	return CommandReceipt{RunID: "bound-run", OperationID: id}, nil
}

func TestRunQueriesAuthorizeBeforeReading(t *testing.T) {
	ctx, p := context.Background(), Principal{TenantID: "tenant", EnvironmentRef: "env"}
	open := func(Visibility) (QueryPosition, error) {
		t.Fatal("被拒对象不应先解游标")
		return QueryPosition{}, nil
	}
	for _, tc := range []struct {
		action, opID string
		call         func(*RunQueries) error
	}{
		{"listWorkflowRunEvents", "", func(q *RunQueries) error {
			_, _, err := q.ListEvents(ctx, p, "bound-run", 1, open)
			return err
		}},
		{"listWorkflowNodeExecutions", "", func(q *RunQueries) error {
			_, _, err := q.ListNodes(ctx, p, "bound-run", "", 1, open)
			return err
		}},
		{"getWorkflowRunOperation", "op", func(q *RunQueries) error {
			_, err := q.GetOperation(ctx, p, "op")
			return err
		}},
	} {
		t.Run(tc.action, func(t *testing.T) {
			auth := func(_ context.Context, got Principal, x ObjectAccess) (Visibility, error) {
				wrongRun := x.RunID != "bound-run" ||
					x.TaskID != "real-task" || x.AttemptID != "real-attempt"
				if got != p || x.Action != tc.action || x.OperationID != tc.opID || wrongRun {
					t.Fatalf("对象鉴权坐标错误：%+v %+v", got, x)
				}
				return Visibility{}, ErrPermission
			}
			if err := tc.call(NewRunQueries(deniedQueryStore{}, auth)); !errors.Is(err, ErrPermission) {
				t.Fatalf("未保留对象拒绝：%v", err)
			}
		})
	}
}

func TestEventVisibilityIndependentOfWatermark(t *testing.T) {
	ref := "checkpoint-evidence"
	items := []EventProjection{{Sequence: 9, Kind: "RESULT_AVAILABLE"},
		{Sequence: 10, Kind: "CHECKPOINT", EvidenceRef: &ref}}
	for _, tc := range []struct {
		name       string
		limit      int
		access     Visibility
		count      int
		watermark  int64
		checkpoint *string
	}{
		{"隐藏整页仍推进", 1, Visibility{}, 0, 9, nil},
		{"成果可见不授予检查点证据", 2, Visibility{Result: true}, 2, 10, nil},
		{"检查点可见不授予成果", 2, Visibility{Checkpoint: true}, 1, 10, &ref},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := visibleEvents(items, tc.limit, 8, tc.access)
			if page.Items == nil || len(page.Items) != tc.count || page.More != (tc.limit == 1) ||
				page.NextAfter != tc.watermark {
				t.Fatalf("原始水位或可见页不符：%+v", page)
			}
			if tc.count > 0 && page.Items[tc.count-1].EvidenceRef != tc.checkpoint {
				t.Fatal("检查点证据未独立裁剪")
			}
		})
	}
}
