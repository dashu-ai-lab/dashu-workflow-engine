package application_test

import "testing"

// W3 与双实例验收顺序用例骨架：显式 t.Skip 登记，不视为通过、不提级证据。
// 缺真实组件夹具、arm64 原生同条件复测与责任域联签，详见 docs/fixture-blockers.md。
func TestW3AcceptanceSkeleton(t *testing.T) {
	cases := []struct {
		name   string
		caseID string
	}{
		{"接管", "P1-10-18"},
		{"并行断点", "P1-10-19"},
		{"不能乱跑", "P1-10-20"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Skip(tc.caseID + " 需真实双实例夹具与独立联签，保持未测试／GATE_PENDING")
		})
	}
}
