package domain_test

import (
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
)

func TestCompileSeal(t *testing.T) {
	gates := domain.DefaultGateSet()
	cases := []struct {
		name    string
		mutate  func(*domain.Seal)
		wantErr bool
	}{
		{"首期本地切片可编译", func(*domain.Seal) {}, false},
		{"摘要形态不符", func(s *domain.Seal) { s.DefinitionDigest = "latest" }, true},
		{"以草稿用途补缺", func(s *domain.Seal) { s.Purpose = "DRAFT" }, true},
		{"缺确切版本", func(s *domain.Seal) { s.VersionID = "" }, true},
		{"处理器摘要不符", func(s *domain.Seal) {
			s.Nodes[0].ContractDigest = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
		}, true},
		{"独立 join 节点被拒", func(s *domain.Seal) { s.Nodes[0].Type = "join" }, true},
		{"未知节点类型被拒", func(s *domain.Seal) { s.Nodes[0].Type = "unknown-handler" }, true},
		{"未准入 mcp_tool 被拒", func(s *domain.Seal) { s.Nodes[0].Type = "mcp_tool" }, true},
		{"递归环被拒", func(s *domain.Seal) {
			s.Nodes[1].Successors = []string{"start"}
		}, true},
		{"DSL 携带凭据", func(s *domain.Seal) {
			s.Nodes[0].Inputs = map[string]domain.Expression{"secret": {Literal: "value"}}
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seal := validSeal()
			tc.mutate(&seal)
			_, err := domain.Compile(seal, gates)
			if (err != nil) != tc.wantErr {
				t.Fatalf("期望错误=%v，得到 %v", tc.wantErr, err)
			}
		})
	}
}

func TestW3Gate(t *testing.T) {
	t.Run("未联签多入边图明确拒绝", func(t *testing.T) {
		seal := validSeal()
		seal.Nodes[1].Successors = []string{"join"}
		seal.Nodes = append(seal.Nodes, domain.NodeSpec{ID: "join", Type: "assign",
			NodeVersion: "1", ContractDigest: domain.ContractDigestV1()},
			domain.NodeSpec{ID: "side", Type: "assign", NodeVersion: "1",
				ContractDigest: domain.ContractDigestV1(), Successors: []string{"join"}})
		if _, err := domain.Compile(seal, domain.DefaultGateSet()); err == nil {
			t.Fatal("未通过 W3 验收的多入边图应被拒绝，不得串行冒充")
		}
	})
	t.Run("候选全部默认关闭", func(t *testing.T) {
		gates := domain.DefaultGateSet()
		if !gates.AllDisabled() || gates.CanUseW3() || len(gates.Candidates) < 26 {
			t.Fatal("候选清单未保持默认关闭或未完整登记")
		}
		if gates.Enabled("graphon-kernel") {
			t.Fatal("Graphon 候选内核不得启用")
		}
	})
	t.Run("候选逐项默认关闭", func(t *testing.T) {
		items := domain.DefaultCandidates()
		seen := map[string]bool{}
		for _, item := range items {
			item := item
			t.Run(item.ID, func(t *testing.T) {
				if seen[item.ID] {
					t.Fatal("候选标识不得聚合或重复登记")
				}
				seen[item.ID] = true
				if item.Enabled || (item.Status != domain.StatusGatePending &&
					item.Status != domain.StatusUntested) {
					t.Fatal("候选项不得启用或提级")
				}
				if item.Owner == "" || item.Evidence == "" {
					t.Fatal("候选项须逐项登记责任域与所需证据")
				}
			})
		}
		if len(seen) != len(items) {
			t.Fatal("逐项断言未覆盖全部候选")
		}
	})
}

func TestStateMachine(t *testing.T) {
	cases := []struct {
		name, from, to string
		want           bool
	}{
		{"受理后运行", domain.StateQueued, domain.StateRunning, true},
		{"运行中停驻", domain.StateRunning, domain.StateWaiting, true},
		{"取消受理", domain.StateRunning, domain.StateCancelling, true},
		{"未知副作用不得合成终态", domain.StateRunning, domain.StateCancelled, false},
		{"终态不可恢复", domain.StateSucceeded, domain.StateRunning, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := domain.CanTransition(tc.from, tc.to); got != tc.want {
				t.Fatalf("期望 %v，得到 %v", tc.want, got)
			}
		})
	}
}

func TestFactsAndFences(t *testing.T) {
	t.Run("未知回执不推进", func(t *testing.T) {
		if domain.FactAllowsCommit(domain.FactUnknown, true) ||
			domain.FactAllowsCommit(domain.FactPending, true) ||
			!domain.FactIsUnknown(domain.FactUnknown) {
			t.Fatal("PENDING/UNKNOWN 不得收口为 COMMITTED")
		}
	})
	t.Run("在途工作不进入 WAITING", func(t *testing.T) {
		if domain.CanEnterWaiting(1, 0) || domain.CanEnterWaiting(0, 1) ||
			!domain.CanEnterWaiting(0, 0) {
			t.Fatal("仅无就绪与在途工作时才允许停驻")
		}
	})
	t.Run("取消终态需双重确认", func(t *testing.T) {
		if domain.CanCancelFinal(true, false) || !domain.CanCancelFinal(true, true) {
			t.Fatal("在途结果未确认时不得进入 CANCELLED")
		}
	})
	t.Run("纪元严格递增与租约围栏", func(t *testing.T) {
		if !domain.EpochAdvances(1, 2) || domain.EpochAdvances(2, 2) {
			t.Fatal("纪元必须严格递增")
		}
		if !domain.LeaseHolds(10, 20, "a", "a", 2, 2) ||
			domain.LeaseHolds(10, 20, "a", "b", 2, 2) {
			t.Fatal("租约与纪元围栏判定错误")
		}
	})
}

func TestVariablePool(t *testing.T) {
	scope := domain.Scope{Path: "/", Outputs: map[string]map[string]domain.Value{
		"a": {"text": {Present: true, Data: "value"}},
	}}
	cases := []struct {
		name    string
		expr    domain.Expression
		wantErr bool
	}{
		{"literal 取值", domain.Expression{Literal: "x"}, false},
		{"var 逐项取值", domain.Expression{Var: []string{"a", "text"}}, false},
		{"object 逐项解析", domain.Expression{Object: map[string]domain.Expression{
			"k": {Literal: "v"}}}, false},
		{"兄弟分支越界读取", domain.Expression{Var: []string{"b", "text"}}, true},
		{"缺失字段不以空值补齐", domain.Expression{Var: []string{"a", "missing"}}, true},
		{"多种表达式混用", domain.Expression{Literal: "x", Var: []string{"a", "text"}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := domain.Resolve(tc.expr, scope)
			if (err != nil) != tc.wantErr {
				t.Fatalf("期望错误=%v，得到 %v", tc.wantErr, err)
			}
		})
	}
	t.Run("大文本受保护引用", func(t *testing.T) {
		if _, err := domain.ProtectLargeText("ref", 1024*1024+1); err == nil {
			t.Fatal("状态正文超过 1 MiB 应被拒绝")
		}
	})
}

func validSeal() domain.Seal {
	return domain.Seal{WorkflowID: "wf", VersionID: "v1", Purpose: domain.PurposeRelease,
		DefinitionDigest: domain.ContractDigestV1(), ManifestDigest: domain.ContractDigestV1(),
		SchemaVersion: "workflow-dsl-v1",
		Nodes: []domain.NodeSpec{
			{ID: "start", Type: "start", NodeVersion: "1",
				ContractDigest: domain.ContractDigestV1(), Successors: []string{"end"}},
			{ID: "end", Type: "end", NodeVersion: "1", ContractDigest: domain.ContractDigestV1()},
		}}
}
