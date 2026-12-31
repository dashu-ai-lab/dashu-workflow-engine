package domain_test

import (
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
)

func TestLockOrderAndRegistry(t *testing.T) {
	t.Run("固定加锁顺序", func(t *testing.T) {
		if err := domain.ValidateLockOrder([]string{"attempt", "decision", "run"}); err != nil {
			t.Fatalf("固定顺序应通过: %v", err)
		}
	})
	t.Run("加锁顺序倒置被拒", func(t *testing.T) {
		if err := domain.ValidateLockOrder([]string{"run", "decision", "attempt"}); err == nil {
			t.Fatal("先锁运行父行必须被拒绝")
		}
	})
	t.Run("写后确认不从滞后副本读取", func(t *testing.T) {
		if domain.WriteAfterConfirm("replica") || !domain.WriteAfterConfirm("primary") {
			t.Fatal("写后确认必须走主库")
		}
	})
}

// localProcessor 是测试内处理器，只声明支持摘要且不推进后继。
type localProcessor struct{}

func (localProcessor) Supports() string { return domain.ContractDigestV1() }
func (localProcessor) Execute(_ domain.NodeSpec, _ map[string]interface{}) (map[string]interface{}, error) {
	return map[string]interface{}{}, nil
}

func TestProcessorBinding(t *testing.T) {
	t.Run("摘要不符拒绝调度", func(t *testing.T) {
		registry := domain.NewRegistry()
		if err := registry.Register(localProcessor{}); err != nil {
			t.Fatalf("登记处理器失败: %v", err)
		}
		node := domain.NodeSpec{ID: "a", Type: "assign", NodeVersion: "1",
			ContractDigest: "sha256:0000000000000000000000000000000000000000000000000000000000000000"}
		if _, err := registry.Bind(node); err == nil {
			t.Fatal("契约摘要不符应拒绝正式调度")
		}
	})
	t.Run("目标环境能力按实际装配", func(t *testing.T) {
		registry := domain.NewRegistry()
		if registry.CapabilityStatus(domain.ContractDigestV1()) != "DISABLED" {
			t.Fatal("未装配处理器不得宣称 AVAILABLE")
		}
		_ = registry.Register(localProcessor{})
		if registry.CapabilityStatus(domain.ContractDigestV1()) != "AVAILABLE" {
			t.Fatal("装配后应如实反映目标环境能力")
		}
	})
}
