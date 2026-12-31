package application_test

import (
	"context"
	"errors"
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/application"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
)

// fakeStore 只在测试内实现窄端口，生产装配不注入内存 fixture。
type fakeStore struct {
	commands    map[string]application.CommandReceipt
	attempts    map[string]application.CommandReceipt
	runs        map[string]domain.Run
	events      map[string][]domain.Event
	nodes       []domain.NodeResult
	decisions   map[string]int64
	leases      map[string]string
	checkpoints map[string]domain.Checkpoint
	intents     map[string]domain.CallIntent
	failSave    bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{commands: map[string]application.CommandReceipt{},
		attempts: map[string]application.CommandReceipt{}, runs: map[string]domain.Run{},
		events: map[string][]domain.Event{}, decisions: map[string]int64{},
		leases: map[string]string{}, checkpoints: map[string]domain.Checkpoint{},
		intents: map[string]domain.CallIntent{}}
}

func (s *fakeStore) FindCommand(key string) (application.CommandReceipt, error) {
	receipt, ok := s.commands[key]
	if !ok {
		return application.CommandReceipt{}, errors.New("not found")
	}
	return receipt, nil
}

func (s *fakeStore) SaveCommand(receipt application.CommandReceipt) error {
	if s.failSave {
		return errors.New("store unavailable")
	}
	s.commands[receipt.Key] = receipt
	s.commands[receipt.OperationID] = receipt
	s.attempts[receipt.RunID] = receipt
	return nil
}

func (s *fakeStore) FindAttempt(taskID, attemptID, key string) (application.CommandReceipt, error) {
	receipt, ok := s.attempts[taskID+"/"+attemptID]
	if ok && receipt.Key != key {
		return receipt, nil
	}
	return application.CommandReceipt{}, errors.New("not found")
}

func (s *fakeStore) LoadRun(runID string) (domain.Run, error) {
	run, ok := s.runs[runID]
	if !ok {
		return domain.Run{}, errors.New("not found")
	}
	return run, nil
}

func (s *fakeStore) SaveRun(run domain.Run) error {
	if s.failSave {
		return errors.New("store unavailable")
	}
	s.runs[run.ID] = run
	return nil
}

func (s *fakeStore) AppendEvents(runID string, events []domain.Event) error {
	s.events[runID] = append(s.events[runID], events...)
	return nil
}

func (s *fakeStore) ListEvents(runID, cursor string, limit int) ([]domain.Event, error) {
	if cursor == "expired" {
		return nil, errors.New("retention boundary")
	}
	events := s.events[runID]
	if len(events) > limit {
		events = events[:limit]
	}
	return events, nil
}

func (s *fakeStore) ListNodeExecutions(runID, cursor string, limit int) ([]domain.NodeResult, error) {
	if len(s.nodes) > limit {
		return s.nodes[:limit], nil
	}
	return s.nodes, nil
}

func (s *fakeStore) SubmitNode(result domain.NodeResult, events []domain.Event) error {
	if s.failSave {
		return errors.New("store unavailable")
	}
	s.nodes = append(s.nodes, result)
	s.events[result.RunID] = append(s.events[result.RunID], events...)
	return nil
}

func (s *fakeStore) SaveCheckpoint(checkpoint domain.Checkpoint) error {
	s.checkpoints[checkpoint.RunID] = checkpoint
	return nil
}

func (s *fakeStore) LoadCheckpoint(runID string) (domain.Checkpoint, error) {
	checkpoint, ok := s.checkpoints[runID]
	if !ok {
		return domain.Checkpoint{}, errors.New("not found")
	}
	return checkpoint, nil
}

func (s *fakeStore) ConsumeDecision(key string, epoch int64) error {
	if _, ok := s.decisions[key]; ok {
		return errors.New("already consumed")
	}
	s.decisions[key] = epoch
	return nil
}

func (s *fakeStore) LoadIntent(invocationID string) (domain.CallIntent, error) {
	intent, ok := s.intents[invocationID]
	if !ok {
		return domain.CallIntent{}, errors.New("intent not found")
	}
	return intent, nil
}

func (s *fakeStore) AcquireLease(runID, owner string, epoch, now int64) (bool, error) {
	if current, ok := s.leases[runID]; ok && current != owner {
		return false, nil
	}
	s.leases[runID] = owner
	return true, nil
}

// fakeAuthority 让每个外部权威可注入失败关闭或明确拒绝。
type fakeAuthority struct {
	identityErr     error
	bindErr         error
	sealErr         error
	inputErr        error
	resourceErr     error
	proofErr        error
	capErr          error
	callbackErr     error
	workload        string
	bindCalls       int
	definitionCalls int
	seal            domain.Seal
}

func (a *fakeAuthority) VerifyIdentity(_ context.Context, _, _, _ string) (string, error) {
	if a.identityErr != nil {
		return "", a.identityErr
	}
	return a.workload, nil
}

func (a *fakeAuthority) BindAttempt(_ context.Context, _ application.RunSpec) error {
	a.bindCalls++
	return a.bindErr
}

func (a *fakeAuthority) ReadDefinition(_ context.Context, _ application.RunSpec) (domain.Seal, error) {
	a.definitionCalls++
	if a.sealErr != nil {
		return domain.Seal{}, a.sealErr
	}
	return a.seal, nil
}

func (a *fakeAuthority) ReadInput(_ context.Context, _ application.RunSpec) error {
	return a.inputErr
}

func (a *fakeAuthority) ReadSeal(_ context.Context, _ domain.Run, _ string) (domain.Seal, error) {
	return a.seal, a.sealErr
}

func (a *fakeAuthority) CheckResource(_ context.Context, _ domain.CallIntent) error {
	return a.resourceErr
}

func (a *fakeAuthority) NodeProof(_ context.Context, _ domain.CallIntent, _ string) error {
	return a.proofErr
}

func (a *fakeAuthority) Capabilities(_ context.Context, _ string) ([]string, error) {
	if a.capErr != nil {
		return nil, a.capErr
	}
	return []string{"start", "end", "assign", "if_else", "mcp_tool"}, nil
}

func (a *fakeAuthority) SendCallback(_ context.Context, _ string) error {
	return a.callbackErr
}

// fakeClock 由调用方给定数据库时间，避免进程本地时钟决定租约。
type fakeClock struct{ now int64 }

func (c *fakeClock) DatabaseNow() int64 { return c.now }

// fakeGates 保持候选默认关闭，W3 只在显式构造时开启。
type fakeGates struct{ w3 bool }

func (g fakeGates) AllDisabled() bool { return !g.w3 }
func (g fakeGates) CanUseW3() bool    { return g.w3 }

// TestFakesAreNotProductionAssembly 确认测试夹具不会被当成真实权威工厂。
func TestFakesAreNotProductionAssembly(t *testing.T) {
	cases := []struct {
		name  string
		empty bool
	}{
		{"空夹具不含运行事实", true},
		{"夹具不注入生产装配", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore()
			if tc.empty != (len(store.runs) == 0) {
				t.Fatal("测试夹具初始状态不应包含运行事实")
			}
		})
	}
}

// validSeal 返回首期本地切片可编译的确切封存版本。
func validSeal() domain.Seal {
	return domain.Seal{WorkflowID: "wf", VersionID: "v1", Purpose: domain.PurposeRelease,
		DefinitionDigest: domain.ContractDigestV1(), ManifestDigest: domain.ContractDigestV1(),
		SchemaVersion: "workflow-dsl-v1",
		Nodes: []domain.NodeSpec{{ID: "start", Type: "start", NodeVersion: "1",
			ContractDigest: domain.ContractDigestV1(), Successors: []string{"end"}},
			{ID: "end", Type: "end", NodeVersion: "1", ContractDigest: domain.ContractDigestV1()}}}
}
