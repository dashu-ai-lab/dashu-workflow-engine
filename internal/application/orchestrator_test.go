package application_test

import (
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/application"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

func TestAdvanceFourPhases(t *testing.T) {
	t.Run("串行是并发上限为一的依赖图", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateRunning,
			Epoch: 1, Seal: validSeal()}
		result, err := newEngine(t, store, authority).Advance("run-1", nil, domain.DefaultGateSet())
		if err != nil || len(result.Phases) != 4 || len(result.Ready) != 1 {
			t.Fatalf("期望四步推进与单个就绪节点，得到 %v %+v", err, result)
		}
	})
	t.Run("派生索引丢失后可重建", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateRunning,
			Epoch: 2, Seal: validSeal()}
		committed := []domain.NodeResult{{NodeID: "start", State: domain.NodeSucceeded}}
		result, err := newEngine(t, store, authority).Advance("run-1", committed, domain.DefaultGateSet())
		if err != nil || len(result.Ready) != 1 || result.Ready[0] != "end" {
			t.Fatalf("期望由已提交事实重建出 end，得到 %v %+v", err, result)
		}
	})
}

func TestInterventionGate(t *testing.T) {
	t.Run("未联签不开放人工介入", func(t *testing.T) {
		err := newEngine(t, newFakeStore(), &fakeAuthority{}).W3InterventionAllowed()
		assertCode(t, err, specconst.CodeConflict)
	})
	t.Run("检查点未持久化不投递", func(t *testing.T) {
		intervention := application.NewIntervention()
		err := intervention.Persist(application.WaitDirective{RunID: "run-1", NodeID: "human",
			WaitKey: "wait-1", Checkpoint: "cp-1"}, false)
		assertCode(t, err, specconst.CodeConflict)
	})
	t.Run("重复与同键异义回传", func(t *testing.T) {
		intervention := application.NewIntervention()
		directive := application.WaitDirective{RunID: "run-1", NodeID: "human",
			WaitKey: "wait-1", Checkpoint: "cp-1"}
		if err := intervention.Persist(directive, true); err != nil {
			t.Fatalf("持久化失败: %v", err)
		}
		if _, err := intervention.Deliver("wait-1", "HANDLED"); err != nil {
			t.Fatalf("首次办理失败: %v", err)
		}
		if _, err := intervention.Deliver("wait-1", "HANDLED"); err != nil {
			t.Fatalf("重复回传应读取原处置结果: %v", err)
		}
		_, err := intervention.Deliver("wait-1", "TIMEOUT")
		assertCode(t, err, specconst.CodeIdempotencyMismatch)
	})
	t.Run("办理决定不合法", func(t *testing.T) {
		intervention := application.NewIntervention()
		_ = intervention.Persist(application.WaitDirective{RunID: "run-1", NodeID: "human",
			WaitKey: "wait-1", Checkpoint: "cp-1"}, true)
		if _, err := intervention.Deliver("wait-1", "CLIENT_REPORTED_SUCCESS"); err == nil {
			t.Fatal("客户端自报成功不得解锁节点")
		}
	})
}
