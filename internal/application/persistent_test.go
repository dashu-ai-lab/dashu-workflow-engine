package application

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"dashu-ai/workflow-engine/internal/domain"
)

// runnerPorts 只记录应用所见的时序；锁和提交语义由根包实库用例另行验证。
type runnerPorts struct {
	calls       []string
	dispatch    Dispatch
	version     Version
	progress    LocalProgress
	intentErr   error
	resultErr   error
	finishErr   error
	versionErr  error
	inputErr    error
	failureCode RunFailureCode
}

func (p *runnerPorts) note(call string) { p.calls = append(p.calls, call) }

func (p *runnerPorts) LoadDispatch(context.Context, ExecutionOwner) (Dispatch, error) {
	p.note("read")
	return p.dispatch, nil
}

func (p *runnerPorts) LoadVersion(context.Context, Dispatch) (Version, error) {
	return p.version, p.versionErr
}

func (p *runnerPorts) LoadInput(context.Context, Dispatch) (json.RawMessage, error) {
	return json.RawMessage(`{}`), p.inputErr
}

func (p *runnerPorts) LoadProgress(context.Context, ExecutionOwner) (LocalProgress, error) {
	p.note("checkpoint")
	return p.progress, nil
}

func (p *runnerPorts) PauseAtBoundary(context.Context, ExecutionOwner, Dispatch, string, LocalProgress) error {
	p.note("pause-boundary")
	return nil
}

func (p *runnerPorts) OpenNode(_ context.Context, _ ExecutionOwner, id string) (string, error) {
	p.note("open:" + id)
	return id, nil
}

func (p *runnerPorts) SkipNode(_ context.Context, _ ExecutionOwner, id string) error {
	p.note("skip:" + id)
	return nil
}

func (p *runnerPorts) FinishNode(_ context.Context, _ ExecutionOwner, id string, state State, _ string) error {
	p.note("node:" + id + ":" + string(state))
	return nil
}

func (p *runnerPorts) BeginResultWrite(_ context.Context, _ ExecutionOwner, raw json.RawMessage) error {
	p.note("intent:" + string(raw))
	return p.intentErr
}

func (p *runnerPorts) FreezeUnverifiedRun(context.Context, ExecutionOwner) error {
	p.note("freeze")
	return nil
}

func (p *runnerPorts) FinishRun(_ context.Context, _ ExecutionOwner, state State, ref string) error {
	p.note("terminal:" + string(state) + ":" + ref)
	return p.finishErr
}

func (p *runnerPorts) FailRun(_ context.Context, _ ExecutionOwner, code RunFailureCode) error {
	p.note("terminal:FAILED:")
	p.failureCode = code
	return p.finishErr
}

func (p *runnerPorts) StoreResult(_ context.Context, _ RunCoordinate, raw json.RawMessage) (string, error) {
	p.note("result:" + string(raw))
	return "ref", p.resultErr
}

// verifiedPorts 构造可直接编译的两节点封存图，不跳过双摘要或封存用途核验。
func verifiedPorts(t *testing.T) *runnerPorts {
	t.Helper()
	v := Version{WorkflowID: "flow", VersionID: "v1", Purpose: "DEBUG", Manifest: json.RawMessage(`[]`),
		Definition: json.RawMessage(`{"schema_version":"1.0","workflow_id":"flow","inputs":{},"outputs":{},
		"policy":{},"nodes":[{"id":"start","type":"start","node_version":"1"},
		{"id":"end","type":"end","node_version":"1"}],"edges":[{"source":"start","target":"end"}]}`)}
	digest := func(b json.RawMessage) string {
		t.Helper()
		d, err := domain.CanonicalDigest(b)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	binding := Binding{WorkflowID: "flow", VersionID: "v1", DefinitionDigest: digest(v.Definition),
		ManifestDigest: digest(v.Manifest)}
	return &runnerPorts{version: v,
		dispatch: Dispatch{Purpose: "DEBUG", Binding: binding, Deadline: time.Now().Add(time.Minute)},
		progress: LocalProgress{Next: 1, Pool: map[string]map[string]any{"start": {}},
			Reached: map[string]string{"start": ""}}}
}

func TestPersistentRunnerRecordsKnownFailure(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		version, input, want error
		code                 RunFailureCode
	}{
		{"版本错配", ErrSnapshot, nil, ErrSnapshot, 409001},
		{"输入被撤权", nil, ErrPermission, ErrPermission, 403001},
		{"入参不合法", nil, ErrInput, ErrInput, 400003},
		{"身份权威不可用", ErrAuthorityUnavailable, nil, ErrAuthorityUnavailable, 503002},
		{"其他依赖异常", nil, errors.New("仅测试诊断"), ErrDependencyUnavailable, 503003},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := verifiedPorts(t)
			p.versionErr, p.inputErr = tc.version, tc.input
			runner := NewPersistentRunner(p, p, p, p)
			owner := ExecutionOwner{RunCoordinate: RunCoordinate{Epoch: 1}}
			ref, err := runner.ExecuteClaimed(context.Background(), owner)
			if err != tc.want || ref != "" || p.failureCode != tc.code ||
				!slices.Equal(p.calls, []string{"read", "terminal:FAILED:"}) {
				t.Fatalf("失败事实 = (%v, %q, %d)，操作 = %v", err, ref, p.failureCode, p.calls)
			}
		})
	}
}

func TestPersistentRunnerDoesNotRepeatSideEffects(t *testing.T) {
	failure := errors.New("注入的提交故障")
	prefix := []string{"read", "checkpoint", "open:end", "node:end:SUCCEEDED", "intent:{}"}
	for _, tc := range []struct {
		name   string
		mutate func(*runnerPorts)
		calls  []string
		want   error
	}{
		{"拒绝恢复前缀且不从头执行", func(p *runnerPorts) { p.progress.Next = 0 },
			[]string{"read", "checkpoint", "freeze"}, ErrSnapshot},
		{"意图未确认不得写成果", func(p *runnerPorts) { p.intentErr = failure }, prefix, failure},
		{"成果响应丢失只冻结原纪元", func(p *runnerPorts) { p.resultErr = failure },
			append(slices.Clone(prefix), "result:{}", "freeze"), ErrUnknown},
		{"终态提交响应丢失不返回引用", func(p *runnerPorts) { p.finishErr = failure },
			append(slices.Clone(prefix), "result:{}", "terminal:SUCCEEDED:ref"), ErrUnknown},
		{"已完成前缀不重算且终态先于交付", func(*runnerPorts) {},
			append(slices.Clone(prefix), "result:{}", "terminal:SUCCEEDED:ref"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := verifiedPorts(t)
			tc.mutate(p)
			runner := NewPersistentRunner(p, p, p, p)
			owner := ExecutionOwner{RunCoordinate: RunCoordinate{Epoch: 2}}
			ref, err := runner.ExecuteClaimed(context.Background(), owner)
			wantRef := ""
			if tc.want == nil {
				wantRef = "ref"
			}
			if !errors.Is(err, tc.want) || ref != wantRef {
				t.Fatalf("ref = %q, err = %v, want err = %v", ref, err, tc.want)
			}
			if !slices.Equal(p.calls, tc.calls) {
				t.Fatalf("调用次序 = %v，期望 %v", p.calls, tc.calls)
			}
		})
	}
}
