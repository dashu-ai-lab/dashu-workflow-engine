package application

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"dashu-ai/workflow-engine/internal/domain"
)

// managedPorts 仅验证应用端口的顺序和失败关闭；不是实际市场、Identity 或网关的实现。
type managedPorts struct {
	*runnerPorts
	fault   string
	intent  InvocationIntent
	binding MCPBinding
	sends   int
}

func (p *managedPorts) Resolve(_ context.Context, _ Dispatch, b MCPBinding) (MCPResolution, error) {
	p.note("resolve")
	v := MCPResolution{Binding: b, AuthorizationRef: "node-auth", ResourceVersionRef: "fixed-version",
		ToolRef: "query", ReadOnly: p.fault != "write"}
	if p.fault == "drift" {
		v.Binding.Dependency.InterfaceDigest = "other"
	}
	return v, nil
}

func (p *managedPorts) RecordIntent(_ context.Context, _ ExecutionOwner, _ string, v InvocationIntent) (string, error) {
	p.note("call-intent")
	p.intent = v
	if p.fault == "intent" {
		return "", ErrConflict
	}
	if p.fault == "intent-mismatch" {
		return "other", nil
	}
	return v.InvocationID, nil
}

func (p *managedPorts) Authorize(_ context.Context, b MCPBinding) (AuthorizedMCP, error) {
	p.note("authorize")
	p.binding = b
	if p.fault == "revoke" || b.Intent != p.intent {
		return nil, ErrPermission
	}
	return p, nil
}

func (p *managedPorts) MarkDispatched(_ context.Context, _ ExecutionOwner, _ string, invocation string) error {
	p.note("dispatched")
	if p.fault == "mark" || invocation != p.intent.InvocationID {
		return ErrConflict
	}
	return nil
}

func (p *managedPorts) Invoke(_ context.Context, b MCPBinding, raw json.RawMessage) (MCPReceipt, error) {
	p.note("send")
	p.sends++
	if p.fault == "lost" || b != p.binding || !domain.MatchesDigest(raw, b.Intent.RequestDigest) {
		return MCPReceipt{}, ErrUnknown
	}
	r := MCPReceipt{Binding: b, Outcome: InvocationConfirmed, EvidenceRef: "proof", ResultRef: "node-output",
		Result: json.RawMessage(`{"n":9007199254740993}`)}
	r.ResultDigest, _ = domain.CanonicalDigest(r.Result)
	switch p.fault {
	case "not-sent":
		return MCPReceipt{Binding: b, Outcome: InvocationNotSent, EvidenceRef: "not-sent-proof"}, nil
	case "binding":
		r.Binding.Owner.Epoch++
	case "key":
		r.Binding.Intent.IdempotencyKey = "other"
	case "digest":
		r.Result = json.RawMessage(`{"n":1}`)
	case "no-evidence":
		r.EvidenceRef = ""
	case "not-sent-body":
		r.Outcome = InvocationNotSent
	}
	return r, nil
}

func (p *managedPorts) RecordOutcome(_ context.Context, _ ExecutionOwner, _ string, invocation string,
	outcome InvocationOutcome, evidence string,
) error {
	p.note("outcome:" + string(outcome))
	if p.fault == "receipt-commit" || invocation != p.intent.InvocationID ||
		(outcome == InvocationUncertain) != (evidence == "") {
		return ErrConflict
	}
	return nil
}

func managedFixture(t *testing.T, fault string) *managedPorts {
	t.Helper()
	p := verifiedPorts(t)
	p.version.Definition = json.RawMessage(`{"schema_version":"1.0","workflow_id":"flow","inputs":{},
		"outputs":{"n":{"type":"integer"}},"policy":{},"nodes":[
		{"id":"start","type":"start","node_version":"1"},
		{"id":"query","type":"mcp_tool","node_version":"1","inputs":{"id":{"literal":1}},
		"resource_ref":{"resource_id":"orders","version":"v1","action":"read"}},
		{"id":"end","type":"end","node_version":"1","outputs":{"n":{"var":["query","result","n"]}}}],
		"edges":[{"source":"start","target":"query"},{"source":"query","target":"end"}]}`)
	p.version.Manifest = json.RawMessage(`[{"resource_id":"orders","version":"v1","action":"read",
		"interface_digest":"sha256:` + strings.Repeat("a", 64) + `"}]`)
	var err error
	p.dispatch.Binding.DefinitionDigest, err = domain.CanonicalDigest(p.version.Definition)
	if err != nil {
		t.Fatal(err)
	}
	p.dispatch.Binding.ManifestDigest, err = domain.CanonicalDigest(p.version.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	p.dispatch.TaskID, p.dispatch.AttemptID = "task", "attempt"
	return &managedPorts{runnerPorts: p, fault: fault}
}

func TestManagedMCPDispatchSequence(t *testing.T) {
	prefix := []string{"read", "open:start", "node:start:SUCCEEDED", "open:query", "resolve"}
	intent := append(slices.Clone(prefix), "call-intent")
	auth := append(slices.Clone(intent), "authorize")
	mark := append(slices.Clone(auth), "dispatched")
	send := append(slices.Clone(mark), "send")
	known := append(slices.Clone(send), "outcome:CONFIRMED")
	for _, tc := range []struct {
		fault string
		want  error
		calls []string
		sends int
	}{
		{"write", ErrPermission, append(slices.Clone(prefix), "node:query:FAILED", "terminal:FAILED:"), 0},
		{"drift", ErrPermission, append(slices.Clone(prefix), "node:query:FAILED", "terminal:FAILED:"), 0},
		{"intent", ErrUnknown, append(slices.Clone(intent), "freeze"), 0},
		{"intent-mismatch", ErrUnknown, append(slices.Clone(intent), "freeze"), 0},
		{"revoke", ErrUnknown, append(slices.Clone(auth), "freeze"), 0},
		{"mark", ErrUnknown, append(slices.Clone(mark), "freeze"), 0},
		{"lost", ErrUnknown, append(slices.Clone(send), "outcome:RECOVERY_REQUIRED"), 1},
		{"binding", ErrUnknown, append(slices.Clone(send), "outcome:RECOVERY_REQUIRED"), 1},
		{"key", ErrUnknown, append(slices.Clone(send), "outcome:RECOVERY_REQUIRED"), 1},
		{"digest", ErrUnknown, append(slices.Clone(send), "outcome:RECOVERY_REQUIRED"), 1},
		{"no-evidence", ErrUnknown, append(slices.Clone(send), "outcome:RECOVERY_REQUIRED"), 1},
		{"not-sent-body", ErrUnknown, append(slices.Clone(send), "outcome:RECOVERY_REQUIRED"), 1},
		{"receipt-commit", ErrUnknown, known, 1},
		{"not-sent", ErrNotSent, append(slices.Clone(send), "outcome:NOT_SENT", "node:query:FAILED",
			"terminal:FAILED:"), 1},
		{"success", nil, append(slices.Clone(known), "node:query:SUCCEEDED", "open:end", "node:end:SUCCEEDED",
			`intent:{"n":9007199254740993}`, `result:{"n":9007199254740993}`, "terminal:SUCCEEDED:ref"), 1},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			p := managedFixture(t, tc.fault)
			runner, err := NewPersistentManagedRunner(p, p, p, p, p, p)
			if err != nil {
				t.Fatal(err)
			}
			owner := ExecutionOwner{RunCoordinate: RunCoordinate{Epoch: 1}}
			ref, err := runner.ExecuteClaimed(context.Background(), owner)
			if !errors.Is(err, tc.want) || (tc.want == nil) != (ref == "ref") {
				t.Fatalf("ref = %q, err = %v, want = %v", ref, err, tc.want)
			}
			if p.sends != tc.sends || !slices.Equal(p.calls, tc.calls) {
				t.Fatalf("发送 %d，路径 %v，期望 %d / %v", p.sends, p.calls, tc.sends, tc.calls)
			}
		})
	}
}

func TestManagedMCPDefaultAndRecoveryGate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ready bool
		epoch int64
		calls []string
	}{
		{"默认宿主", false, 1, []string{"read", "terminal:FAILED:"}},
		{"非首纪元不重跑", true, 2, []string{"read", "freeze"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := managedFixture(t, "success")
			runner := NewPersistentRunner(p, p, p, p)
			if tc.ready {
				var err error
				runner, err = NewPersistentManagedRunner(p, p, p, p, p, p)
				if err != nil {
					t.Fatal(err)
				}
			}
			owner := ExecutionOwner{RunCoordinate: RunCoordinate{Epoch: tc.epoch}}
			ref, err := runner.ExecuteClaimed(context.Background(), owner)
			if !errors.Is(err, ErrDefinition) || ref != "" || p.sends != 0 ||
				!slices.Equal(p.calls, tc.calls) {
				t.Fatalf("未阻断外部执行：ref=%q，err=%v，路径=%v", ref, err, p.calls)
			}
		})
	}
}
