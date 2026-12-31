package domain

import (
	"encoding/json"
	"reflect"
)

// Step 是调度器所需的节点描述，不包含可变表达式或计划索引。
type Step struct {
	ID        string
	Type      string
	TimeoutMS int
}

// StartID 是初始化变量池所用的唯一入口标识。
func (p *Plan) StartID() string { return p.startID }

// StepCount 返回稳定拓扑序大小；恢复游标以该顺序为准。
func (p *Plan) StepCount() int { return len(p.order) }

// StepAt 返回已校验游标对应的节点副本，不公开底层切片。
func (p *Plan) StepAt(index int) Step {
	n := p.nodes[p.order[index]]
	return Step{ID: n.ID, Type: n.Type, TimeoutMS: n.TimeoutMS}
}

// HasExternalDependencies 不代表外部资源获权，只用于筛掉本地执行不接受的图。
func (p *Plan) HasExternalDependencies() bool { return len(p.deps) != 0 }

// IsActive 只接受到达源节点且匹配已决端口的边；跳过节点不会激活后继。
func (p *Plan) IsActive(nodeID string, reached map[string]string) bool {
	if nodeID == p.startID {
		return true
	}
	for _, edge := range p.in[nodeID] {
		if branch, ok := reached[edge.Source]; ok && branch == edge.Port {
			return true
		}
	}
	return false
}

// ValidPrefix 只核对固定计划的前缀、端口和权威输入，不重新求值已完成节点。
// 按同一拓扑序识别跳过的节点，不接受多余状态或越过结束节点的游标。
func (p *Plan) ValidPrefix(
	input map[string]any, next int, pool map[string]map[string]any, reached map[string]string,
) bool {
	if next <= 0 || next >= len(p.order) || !reflect.DeepEqual(input, pool[p.startID]) {
		return false
	}
	completed := 0
	for _, id := range p.order[:next] {
		port, hasReached := reached[id]
		_, hasValues := pool[id]
		active := p.IsActive(id, reached)
		if hasReached != active || hasValues != active {
			return false
		}
		if !active {
			continue
		}
		typ := p.nodes[id].Type
		branch := typ == "if_else"
		if typ == "end" || branch && port != "true" && port != "false" || !branch && port != "" {
			return false
		}
		completed++
	}
	return len(pool) == completed && len(reached) == completed
}

// CheckInput 不把输入快照的空对象与 null 混同，数字保留原 JSON 表示。
func (p *Plan) CheckInput(raw json.RawMessage) (map[string]any, error) {
	var input map[string]any
	if _, err := CanonicalDigest(raw); err != nil || decodeJSON(raw, &input) != nil || input == nil {
		return nil, ErrInput
	}
	return input, validateValues(p.def.Input, input)
}

// EvaluateLocal 只对当前运行变量求值，不读时钟、不查库、不调用资源。
func (p *Plan) EvaluateLocal(id string, pool map[string]map[string]any) (map[string]any, string, error) {
	n := p.nodes[id]
	switch n.Type {
	case "start":
		return pool[n.ID], "", nil
	case "assign", "end", "aggregate", "list_transform", "template":
		v, err := resolve(n.Outputs, pool)
		if err == nil && p.candidate {
			// 单个合法运算的多个输出仍可能放大状态；写入变量池前检查整组结果。
			budget := maxOpBudget
			if !withinPayload(v, &budget) {
				return nil, "", ErrInput
			}
		}
		if err == nil && n.Type == "end" {
			err = validateValues(p.def.Output, v)
		}
		return v, "", err
	case "if_else":
		v, err := resolve(n.Inputs, pool)
		condition, ok := v["condition"].(bool)
		if err != nil || !ok {
			return nil, "", ErrInput
		}
		if condition {
			return nil, "true", nil
		}
		return nil, "false", nil
	default:
		return nil, "", ErrDefinition
	}
}

// ResolveToolCall 返回编译时固定的依赖和本次参数；授权、记账与发送由应用层处理。
func (p *Plan) ResolveToolCall(id string, pool map[string]map[string]any) (Dependency, map[string]any, error) {
	n := p.nodes[id]
	if n.Type != "mcp_tool" || n.Resource == nil {
		return Dependency{}, nil, ErrDefinition
	}
	args, err := resolve(n.Inputs, pool)
	return p.deps[*n.Resource], args, err
}
