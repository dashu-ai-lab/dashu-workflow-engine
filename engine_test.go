package workflowengine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kaiwu-ai/workflow-engine/internal/domain"
)

const orderGraph = `{
 "schema_version":"1.0","workflow_id":"orders","policy":{},
 "inputs":{"order_id":{"type":"string","required":true}},
 "outputs":{"order":{"type":"object","required":true}},
 "nodes":[{"id":"start","type":"start","node_version":"1"},
 {"id":"lookup","type":"mcp_tool","node_version":"1",
  "resource_ref":{"resource_id":"orders","version":"1","action":"get_order"},
  "inputs":{"order_id":{"var":["start","order_id"]}}},
 {"id":"end","type":"end","node_version":"1","outputs":{"order":{"var":["lookup","result"]}}}],
 "edges":[{"source":"start","target":"lookup"},{"source":"lookup","target":"end"}]}`

const orderManifest = `[{"resource_id":"orders","version":"1","action":"get_order",` +
	`"interface_digest":"sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}]`

const branchGraph = `{
 "schema_version":"1.0","workflow_id":"orders","policy":{},
 "inputs":{"use_left":{"type":"boolean","required":true}},"outputs":{"chosen":{"type":"boolean"}},
 "nodes":[{"id":"start","type":"start","node_version":"1"},
 {"id":"choose","type":"if_else","node_version":"1","inputs":{"condition":{"var":["start","use_left"]}}},
 {"id":"left","type":"assign","node_version":"1","outputs":{"v":{"literal":"l"}}},
 {"id":"right","type":"assign","node_version":"1","outputs":{"v":{"literal":"r"}}},
 {"id":"end","type":"end","node_version":"1","outputs":{"chosen":{"var":["start","use_left"]}}}],
 "edges":[{"source":"start","target":"choose"},{"source":"choose","target":"left","source_port":"true"},
 {"source":"choose","target":"right","source_port":"false"},{"source":"left","target":"end"},
 {"source":"right","target":"end"}]}`

type fixture struct {
	version Version
	input   json.RawMessage
}

func (f fixture) LoadVersion(context.Context, Dispatch) (Version, error) { return f.version, nil }
func (f fixture) LoadInput(context.Context, Dispatch) (json.RawMessage, error) {
	return f.input, nil
}

type guard struct{ callErr error }

func (guard) AuthorizeDispatch(context.Context, Dispatch) error { return nil }
func (g guard) AuthorizeCall(context.Context, Call) error       { return g.callErr }

type mcpFunc func(context.Context, Call) (json.RawMessage, error)

func (f mcpFunc) Invoke(ctx context.Context, c Call) (json.RawMessage, error) { return f(ctx, c) }

func newFixture(t *testing.T, graph, manifest, input string) (fixture, Dispatch) {
	t.Helper()
	mutable := fixture{
		version: Version{WorkflowID: "orders", VersionID: "v1", Purpose: "RELEASE_CANDIDATE",
			Definition: json.RawMessage(graph), Manifest: json.RawMessage(manifest)},
		input: json.RawMessage(input),
	}
	b := Binding{WorkflowID: "orders", VersionID: "v1",
		DefinitionDigest: digest(t, graph), ManifestDigest: digest(t, manifest)}
	return mutable, Dispatch{TenantID: "tenant", EnvironmentRef: "test", TaskID: "task",
		AttemptID: "try", GrantRef: "grant", InputRef: "input", ReleaseRef: "release", Purpose: "RELEASE",
		Deadline: time.Now().Add(time.Minute), Binding: b}
}

func digest(t *testing.T, raw string) string {
	t.Helper()
	d, err := CanonicalDigest(json.RawMessage(raw))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func start(t *testing.T, engine *Engine, req Dispatch) Run {
	t.Helper()
	r, err := engine.Start(context.Background(), "original", req)
	if err != nil || r.State != Queued {
		t.Fatalf("start: %+v %v", r, err)
	}
	return r
}

func TestExecuteSample(t *testing.T) {
	cases := []struct {
		name, input string
		guardErr    error
		invokeErr   error
		mutate      bool
		wantErr     error
		state       State
		calls       int
	}{
		{"确切版本正常运行", `{"order_id":"1"}`, nil, nil, false, nil, Succeeded, 1},
		{"值的类型不自动转换", `{"order_id":1}`, nil, nil, false, ErrInput, Failed, 0},
		{"撤权不发出调用", `{"order_id":"1"}`, ErrPermission, nil, false, ErrPermission, Failed, 0},
		{"发送未知待查证", `{"order_id":"1"}`, nil, context.DeadlineExceeded, false,
			ErrUnknown, RecoveryRequired, 1},
		{"确知未发送直接失败", `{"order_id":"1"}`, nil, ErrNotSent, false, ErrNotSent, Failed, 1},
		{"版本摘要漂移", `{"order_id":"1"}`, nil, nil, true, ErrSnapshot, Failed, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, req := newFixture(t, orderGraph, orderManifest, tc.input)
			if tc.mutate {
				f.version.Manifest = json.RawMessage(`[]`)
			}
			calls := 0
			m := mcpFunc(func(_ context.Context, call Call) (json.RawMessage, error) {
				calls++
				if call.Dependency.Action != "get_order" || call.InvocationID == "" ||
					call.InputDigest != digest(t, `{"order_id":"1"}`) {
					t.Fatalf("调用绑定不符: %+v", call)
				}
				return json.RawMessage(`{"status":"created"}`), tc.invokeErr
			})
			e, _ := New(f, guard{tc.guardErr}, m)
			run := start(t, e, req)
			got, err := e.Execute(context.Background(), run.ID)
			if !errors.Is(err, tc.wantErr) || got.State != tc.state || calls != tc.calls {
				t.Fatalf("got state=%s calls=%d err=%v", got.State, calls, err)
			}
			if got.State == Succeeded && string(got.Output) != `{"order":{"status":"created"}}` {
				t.Fatalf("错误输出: %s", got.Output)
			}
			replayed := start(t, e, req)
			if replayed.ID != run.ID || replayed.EventSeq != run.EventSeq || len(replayed.Output) != 0 {
				t.Fatalf("没有返回原始受理回执: %+v", replayed)
			}
			if _, err := e.Execute(context.Background(), run.ID); !errors.Is(err, ErrConflict) {
				t.Fatalf("重复执行未被拒绝: %v", err)
			}
		})
	}
}

func TestBranchAndEventCursor(t *testing.T) {
	for _, tc := range []struct{ name, input, unreachable string }{
		{"左分支", `{"use_left":true}`, "right"}, {"右分支", `{"use_left":false}`, "left"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, req := newFixture(t, branchGraph, `[]`, tc.input)
			e, _ := New(f, guard{}, nil)
			r, err := e.Execute(context.Background(), start(t, e, req).ID)
			if err != nil || r.State != Succeeded {
				t.Fatalf("执行失败: %+v %v", r, err)
			}
			var after uint64
			var skipped bool
			for after < r.EventSeq {
				batch, err := e.Events(r.ID, after, 2)
				if err != nil || len(batch) == 0 {
					t.Fatalf("读取事件失败: %v", err)
				}
				for _, event := range batch {
					after++
					if event.Seq != after {
						t.Fatal("事件序号不连续")
					}
					skipped = skipped || event.NodeID == tc.unreachable && event.State == "SKIPPED"
				}
			}
			if !skipped {
				t.Fatalf("没有跳过 %s", tc.unreachable)
			}
		})
	}
}

func TestCompileRejectsUnsupportedGraphs(t *testing.T) {
	unsafeBranch := strings.Replace(branchGraph, `["start","use_left"]}}}],`, `["left","v"]}}}],`, 1)
	for _, tc := range []struct{ name, graph, manifest string }{
		{"未知版本", strings.Replace(orderGraph, `"node_version":"1"`, `"node_version":"2"`, 1), orderManifest},
		{"回到入口", strings.Replace(orderGraph, `"target":"end"`, `"target":"start"`, 1), orderManifest},
		{"浮动资源版本", strings.Replace(orderGraph, `"version":"1"`, `"version":"latest"`, 1), orderManifest},
		{"变量来自未参与路径", unsafeBranch, `[]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, req := newFixture(t, tc.graph, tc.manifest, `{}`)
			_, err := domain.Compile(f.version, req.Binding, req.Purpose)
			if !errors.Is(err, ErrDefinition) {
				t.Fatalf("预期拒绝未支持定义，实际 %v", err)
			}
		})
	}
}

func TestDispatchAndCancel(t *testing.T) {
	for _, tc := range []struct {
		name    string
		invoke  error
		expects State
	}{
		{"确认未发送可取消", ErrNotSent, Cancelled},
		{"取消后未知不宣称成功", context.Canceled, RecoveryRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			f, req := newFixture(t, orderGraph, orderManifest, `{"order_id":"1"}`)
			entered := make(chan struct{})
			var calls atomic.Int32
			mcp := mcpFunc(func(ctx context.Context, _ Call) (json.RawMessage, error) {
				calls.Add(1)
				close(entered)
				<-ctx.Done()
				return nil, tc.invoke
			})
			e, _ := New(f, guard{}, mcp)
			original := start(t, e, req)
			var wg sync.WaitGroup
			for _, key := range []string{"duplicate-1", "duplicate-2", "original"} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					got, err := e.Start(ctx, key, req)
					if err != nil || got.ID != original.ID {
						t.Errorf("幂等失败: %+v %v", got, err)
					}
				}()
			}
			wg.Wait()
			changed := req
			changed.InputRef = "other"
			if _, err := e.Start(ctx, "original", changed); !errors.Is(err, ErrConflict) {
				t.Fatalf("同键异参未拒绝: %v", err)
			}
			finished := make(chan Run, 1)
			go func() { got, _ := e.Execute(ctx, original.ID); finished <- got }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("未进入受管调用")
			}
			if got, err := e.Cancel(original.ID, original.Epoch); err != nil || got.State != Cancelling {
				t.Fatalf("取消状态错误: %+v %v", got, err)
			}
			if got := <-finished; got.State != tc.expects || calls.Load() != 1 {
				t.Fatalf("终态或调用次数错误: %+v %d", got, calls.Load())
			}
		})
	}
}

func TestCanonicalDigest(t *testing.T) {
	for _, tc := range []struct{ name, raw string }{
		{"重复键", `{"id":1,"id":2}`}, {"第二个 JSON 值", `{}[]`}, {"截断", `{"k": `},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := CanonicalDigest(json.RawMessage(tc.raw)); !errors.Is(err, ErrDefinition) {
				t.Fatalf("不合法 JSON 未拒绝: %v", err)
			}
		})
	}
}
