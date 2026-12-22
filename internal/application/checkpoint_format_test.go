package application

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"kaiwu-ai/workflow-engine/internal/domain"
)

func TestLocalCheckpointFormat(t *testing.T) {
	// 固定重构前的字段顺序和数字词法，避免编解码一起改动时掩盖历史格式不兼容。
	legacy := `{"schema":"local-dag-v1","id":"checkpoint-id",` +
		`"run":{"TenantID":"tenant","EnvironmentRef":"env","RunID":"run","Epoch":1},` +
		`"binding":{"WorkflowID":"wf","VersionID":"v1","DefinitionDigest":"def","ManifestDigest":"manifest"},` +
		`"input_ref":"input","progress":{"next":1,"pool":{"start":{"decimal":9007199254740993}},"reached":{}}}`
	run := RunCoordinate{TenantID: "tenant", EnvironmentRef: "env", RunID: "run", Epoch: 1}
	newEpoch := run
	newEpoch.Epoch++
	for _, tc := range []struct {
		name string
		raw  string
		run  RunCoordinate
		id   string
		want error
	}{
		{"历史格式", legacy, run, "checkpoint-id", nil},
		{"超限正文", legacy + strings.Repeat(" ", domain.MaxJSON), run, "checkpoint-id", ErrSnapshot},
		{"跨纪元", legacy, newEpoch, "checkpoint-id", ErrSnapshot},
		{"错误对象", legacy, run, "other-id", ErrSnapshot},
		{"未知版本", strings.Replace(legacy, "local-dag-v1", "local-dag-v2", 1),
			run, "checkpoint-id", ErrSnapshot},
		{"缺少已选边", strings.Replace(legacy, `"reached":{}`, `"reached":null`, 1),
			run, "checkpoint-id", ErrSnapshot},
		{"额外字段", strings.Replace(legacy, `"next":1`, `"next":1,"extra":1`, 1),
			run, "checkpoint-id", ErrSnapshot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := DecodeLocalCheckpoint(json.RawMessage(tc.raw), tc.run, tc.id)
			if !errors.Is(err, tc.want) {
				t.Fatalf("格式校验结果 = %v，期望 %v", err, tc.want)
			}
			if tc.want != nil {
				return
			}
			raw, digest, err := EncodeLocalCheckpoint(body)
			if err != nil || string(raw) != tc.raw || digest == "" {
				t.Fatalf("历史正文应原样编码并附带规范摘要：%v", err)
			}
		})
	}
}
