package domain

import (
	"encoding/json"
	"errors"
	"testing"
)

// 最小合法图同时覆盖封存校验、拓扑游标以及检查点恢复不应重放前缀的边界。
func TestPlanSnapshotAndPrefix(t *testing.T) {
	v := Version{WorkflowID: "flow", VersionID: "v1", Purpose: "RELEASE_CANDIDATE",
		Definition: json.RawMessage(`{"schema_version":"1.0","workflow_id":"flow","inputs":{},"outputs":{},
		"policy":{},"nodes":[{"id":"start","type":"start","node_version":"1"},
		{"id":"end","type":"end","node_version":"1"}],"edges":[{"source":"start","target":"end"}]}`),
		Manifest: json.RawMessage(`[]`)}
	definition, err := CanonicalDigest(v.Definition)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := CanonicalDigest(v.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	binding := Binding{WorkflowID: "flow", VersionID: "v1", DefinitionDigest: definition, ManifestDigest: manifest}
	if _, err := Compile(v, binding, "DEBUG"); !errors.Is(err, ErrSnapshot) {
		t.Fatalf("发布候选不可当成调试版本：%v", err)
	}
	p, err := Compile(v, binding, "RELEASE")
	if err != nil {
		t.Fatal(err)
	}
	if p.StepCount() != 2 || p.StepAt(0).ID != p.StartID() || p.StepAt(1).Type != "end" {
		t.Fatal("拓扑游标不符合计划")
	}
	for _, tc := range []struct {
		name string
		next int
		port string
		want bool
	}{
		{"首节点已完成", 1, "", true},
		{"游标越过结束节点", 2, "", false},
		{"入口不能产生分支端口", 1, "true", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := map[string]any{}
			pool := map[string]map[string]any{p.StartID(): input}
			reached := map[string]string{p.StartID(): tc.port}
			if got := p.ValidPrefix(input, tc.next, pool, reached); got != tc.want {
				t.Fatalf("前缀检查 = %v，期望 %v", got, tc.want)
			}
		})
	}
}
