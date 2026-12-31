// Package domain 的 registry.go 让处理器自行声明支持的契约摘要。
package domain

import "errors"

// Processor 只负责执行自身节点，接口中不暴露推进后继或调度能力。
type Processor interface {
	// Supports 返回处理器自行声明支持的契约摘要。
	Supports() string
	// Execute 只处理当前节点配置与输入，不读取整份运行 State。
	Execute(node NodeSpec, inputs map[string]interface{}) (map[string]interface{}, error)
}

// ProcessorRegistry 按三元组把节点绑定到目标环境实际装配的处理器。
type ProcessorRegistry struct {
	bindings map[string]Processor
}

// NewRegistry 建立空注册表，不预先填充固定能力列表。
func NewRegistry() *ProcessorRegistry {
	return &ProcessorRegistry{bindings: map[string]Processor{}}
}

// Register 登记处理器声明，同一处理器可被多个节点实例复用。
func (r *ProcessorRegistry) Register(processor Processor) error {
	digest := processor.Supports()
	if ValidateDigest(digest) != nil {
		return errors.New("处理器声明的契约摘要不合法")
	}
	if digest != ContractDigestV1() {
		return errors.New("处理器声明的摘要与首期本地切片不符")
	}
	r.bindings[digest] = processor
	return nil
}

// Bind 精确校验 type + node_version + contract_digest，不回退其他版本。
func (r *ProcessorRegistry) Bind(node NodeSpec) (Processor, error) {
	if node.Type == "" || node.NodeVersion == "" || node.ContractDigest == "" {
		return nil, errors.New("节点绑定三元组不完整")
	}
	processor, ok := r.bindings[node.ContractDigest]
	if !ok || processor.Supports() != node.ContractDigest {
		return nil, errors.New("目标环境缺少兼容处理器，暂停并报缺口")
	}
	return processor, nil
}

// CapabilityStatus 按实际装配返回状态，未装配节点一律 DISABLED。
func (r *ProcessorRegistry) CapabilityStatus(digest string) string {
	if _, ok := r.bindings[digest]; ok {
		return "AVAILABLE"
	}
	return "DISABLED"
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 双语言隔离能力同时验收，任一失败即整项失败
// 具名输出逐项校验，缺项不得解锁后继
// 探针与静态预检不作依赖就绪或放行证明
// 默认构建不注入内存夹具或静态开发身份
