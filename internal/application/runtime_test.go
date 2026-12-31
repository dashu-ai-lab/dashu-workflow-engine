package application_test

import (
	"context"
	"errors"
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/application"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// joinPlan 构造三路并行汇合图，供就绪推导与 W3 门禁反例复用。
func joinPlan() domain.Plan {
	seal := domain.Seal{WorkflowID: "wf", VersionID: "v1", Purpose: domain.PurposeRelease,
		DefinitionDigest: domain.ContractDigestV1(), ManifestDigest: domain.ContractDigestV1(),
		SchemaVersion: "workflow-dsl-v1"}
	node := func(id string, successors ...string) domain.NodeSpec {
		return domain.NodeSpec{ID: id, Type: "assign", NodeVersion: "1",
			ContractDigest: domain.ContractDigestV1(), Successors: successors}
	}
	seal.Nodes = []domain.NodeSpec{node("a", "join"), node("b", "join"), node("c", "join"), node("join")}
	plan, err := domain.Compile(seal, domain.GateSet{W3Enabled: true,
		Candidates: []domain.Candidate{{ID: "W3-parallel", Enabled: true, Status: "OPEN"}}})
	if err != nil {
		panic(err)
	}
	return plan
}

func TestDeriveReady(t *testing.T) {
	cases := []struct {
		name    string
		w3      bool
		results []domain.NodeResult
		want    int
		wantErr bool
	}{
		{"初始三路就绪", true, nil, 3, false},
		{"阻塞一路汇合等待", true, []domain.NodeResult{
			{NodeID: "a", State: domain.NodeSucceeded}, {NodeID: "b", State: domain.NodeSucceeded},
		}, 1, false},
		{"全部有效前驱已提交才汇合一次", true, []domain.NodeResult{
			{NodeID: "a", State: domain.NodeSucceeded}, {NodeID: "b", State: domain.NodeSucceeded},
			{NodeID: "c", State: domain.NodeSucceeded},
		}, 1, false},
		{"未联签多入边图拒绝", false, nil, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ready, err := application.DeriveReady(joinPlan(), tc.results, fakeGates{w3: tc.w3})
			if (err != nil) != tc.wantErr || len(ready) != tc.want {
				t.Fatalf("期望 %d 项就绪、错误=%v，得到 %v、%v", tc.want, tc.wantErr, ready, err)
			}
		})
	}
}

func TestHandoverDecision(t *testing.T) {
	cases := []struct {
		name    string
		result  domain.NodeResult
		intent  domain.CallIntent
		trusted bool
		want    string
	}{
		{"已提交节点跳过", domain.NodeResult{State: domain.NodeSucceeded}, domain.CallIntent{}, false,
			application.HandoverSkipCommitted},
		{"可信回执补提交", domain.NodeResult{}, domain.CallIntent{NodeExecutionID: "node-1",
			InvocationID: "inv-1", ResourceVersionRef: "rv-1", Action: "model.call",
			Phase: "DISPATCHED", AuthorityFact: domain.FactCommitted}, true, application.HandoverApplyReceipt},
		{"证实未发送可领取", domain.NodeResult{}, domain.CallIntent{Phase: "INTENT",
			AuthorityFact: domain.FactNotExecuted}, false, application.HandoverReclaim},
		{"仅无回执按原键对账", domain.NodeResult{}, domain.CallIntent{Phase: "DISPATCHED",
			AuthorityFact: domain.FactUnknown}, false, application.HandoverReconcile},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := application.HandoverDecision(tc.result, tc.intent, tc.trusted)
			if got != tc.want {
				t.Fatalf("期望 %s，得到 %s", tc.want, got)
			}
		})
	}
}

func TestFencesAndCheckpoint(t *testing.T) {
	t.Run("旧纪元发送资格被拒", func(t *testing.T) {
		intent := completeIntent()
		assertCode(t, newEngine(t, newFakeStore(), &fakeAuthority{}).GrantSendFence(
			context.Background(), intent, 2), specconst.CodeConflict)
	})
	t.Run("坐标缺失不得收口", func(t *testing.T) {
		intent := completeIntent()
		intent.Action = ""
		assertCode(t, newEngine(t, newFakeStore(), &fakeAuthority{}).GrantSendFence(
			context.Background(), intent, 1), specconst.CodeConflict)
	})
	t.Run("活动分支消费需独立联签", func(t *testing.T) {
		assertCode(t, newEngine(t, newFakeStore(), &fakeAuthority{}).ConsumeWaitDecision(
			"wait-1", 1, true), specconst.CodeConflict)
	})
	t.Run("孤立对象不具恢复资格", func(t *testing.T) {
		err := newEngine(t, newFakeStore(), &fakeAuthority{}).CheckpointOrder(
			domain.Checkpoint{StateRef: "ref", FormatVersion: "v1"}, true, false)
		assertCode(t, err, specconst.CodeConflict)
	})
	t.Run("迟到提交被围栏拒绝", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{}
		store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateRunning,
			Epoch: 2, LeaseOwner: "instance-a", EventSeq: 3}
		err := newEngine(t, store, authority).SubmitNode(domain.NodeResult{RunID: "run-1",
			Epoch: 1, State: domain.NodeSucceeded}, nil)
		assertCode(t, err, specconst.CodeConflict)
	})
	t.Run("回传按原关联重送", func(t *testing.T) {
		err := newEngine(t, newFakeStore(), &fakeAuthority{callbackErr: errors.New("timeout")}).
			CallbackUntilConfirmed(context.Background(), "run-1", 3)
		assertCode(t, err, specconst.CodeDependencyUnknown)
	})
}

func TestResultEventAndDigest(t *testing.T) {
	t.Run("无授权隐藏成果事件", func(t *testing.T) {
		if application.ResultEventAllowed([]domain.Event{{Kind: domain.EventResultAvailable}}, true, false) {
			t.Fatal("无当前成果授权时不得产生 RESULT_AVAILABLE")
		}
	})
	t.Run("规范化摘要不含认证头", func(t *testing.T) {
		first, err := application.CanonicalDigest("start", "/internal/v1/workflow-runs", map[string]string{"a": "1"})
		if err != nil || domain.ValidateDigest(first) != nil {
			t.Fatalf("摘要形态不合法: %v %s", err, first)
		}
		second, _ := application.CanonicalDigest("start", "/internal/v1/workflow-runs", map[string]string{"a": "1"})
		if first != second {
			t.Fatal("同参数摘要不稳定")
		}
	})
}

// fakeSandbox 只在测试内实现统一沙箱契约，不退回宿主进程。
type fakeSandbox struct {
	readyErr error
	outputs  map[string]interface{}
}

func (s *fakeSandbox) Ensure(_ context.Context, attempt string) (string, error) {
	return "sandbox-" + attempt, nil
}
func (s *fakeSandbox) InspectReady(_ context.Context, _ string, _ []string) error {
	return s.readyErr
}
func (s *fakeSandbox) Attach(_ context.Context, _ string, _ map[string]interface{}) (map[string]interface{}, error) {
	return s.outputs, nil
}
func (s *fakeSandbox) Stop(_ context.Context, _ string) error    { return nil }
func (s *fakeSandbox) Reclaim(_ context.Context, _ string) error { return nil }

func TestSandboxContract(t *testing.T) {
	cases := []struct {
		name    string
		sandbox *fakeSandbox
		want    string
	}{
		{"具名输出齐全", &fakeSandbox{outputs: map[string]interface{}{"result": "ok"}}, "SUCCEEDED"},
		{"输出缺项判失败", &fakeSandbox{outputs: map[string]interface{}{}}, "FAIL"},
		{"隔离能力未验收", &fakeSandbox{readyErr: errors.New("gVisor 未验收"),
			outputs: map[string]interface{}{"result": "ok"}}, "FAIL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result, _ := application.RunSandbox(context.Background(), tc.sandbox, "attempt-1",
				map[string]interface{}{}, []string{"result"})
			if result.Status != tc.want {
				t.Fatalf("期望 %s，得到 %s", tc.want, result.Status)
			}
		})
	}
}
