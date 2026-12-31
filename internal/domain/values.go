package domain

import (
	"encoding/json"
	"strings"
)

// validSchema 限制验证版的字段类型；未实现的子结构规则由解码器明确拒绝。
func validSchema(schema map[string]field) bool {
	if schema == nil {
		return false
	}
	for key, shape := range schema {
		if !isRef(key) {
			return false
		}
		switch shape.Type {
		case "string", "integer", "number", "boolean", "object", "array":
		default:
			return false
		}
	}
	return true
}

// validateValues 同时检查缺失和显式 null，两者在流程输入中有不同含义。
func validateValues(schema map[string]field, values map[string]any) error {
	for k, shape := range schema {
		v, present := values[k]
		if !present && shape.Required || present && !acceptValue(shape, v) {
			return ErrInput
		}
	}
	for k := range values {
		if _, ok := schema[k]; !ok {
			return ErrInput
		}
	}
	return nil
}

func acceptValue(shape field, v any) bool {
	if v == nil {
		return shape.Nullable
	}
	switch n := v.(type) {
	case string:
		return shape.Type == "string"
	case bool:
		return shape.Type == "boolean"
	case json.Number:
		return shape.Type == "number" || shape.Type == "integer" && !strings.ContainsAny(string(n), ".eE")
	case map[string]any:
		return shape.Type == "object"
	case []any:
		return shape.Type == "array"
	default:
		return false
	}
}

// checkReferences 只允许来自必经节点的变量；条件汇合不自动猜测哪个输出应当存在。
// 静态类型表按拓扑序增量构建，保证类型化运算只能引用已编译前驱的声明字段。
func (p *Plan) checkReferences() error {
	dominators := map[string]map[string]bool{}
	vars := map[string]valueType{}
	for key, shape := range p.def.Input {
		vars[varKey(p.startID, key)] = valueType(shape.Type)
	}
	for _, id := range p.order {
		ancestors := guaranteed(p.in[id], dominators)
		n := p.nodes[id]
		if !p.validExpressions(n.Inputs, ancestors, vars) ||
			!p.validExpressions(n.Outputs, ancestors, vars) {
			return ErrDefinition
		}
		if n.Type == "end" && !p.validOutputs(p.def.Output, n.Outputs, vars) {
			return ErrDefinition
		}
		if p.candidate && n.Type == "if_else" {
			t, known := argType(n.Inputs["condition"], 0, vars)
			if !known || t != typeBoolean {
				return ErrDefinition
			}
		}
		p.recordTypes(id, n, vars)
		ancestors[id] = true
		dominators[id] = ancestors
	}
	return nil
}

// guaranteed 取所有可能前驱路径的交集，避免分支跳过后读取不存在的变量。
func guaranteed(parents []edge, dom map[string]map[string]bool) map[string]bool {
	result := map[string]bool{}
	if len(parents) == 0 {
		return result
	}
	for k := range dom[parents[0].Source] {
		result[k] = true
	}
	for _, parent := range parents[1:] {
		for k := range result {
			if !dom[parent.Source][k] {
				delete(result, k)
			}
		}
	}
	return result
}

func (p *Plan) validExpressions(
	exprs map[string]expression, valid map[string]bool, vars map[string]valueType,
) bool {
	for k, e := range exprs {
		if !isRef(k) || !p.validExpression(e, valid, vars, 0) {
			return false
		}
	}
	return true
}

func (p *Plan) hasValue(nodeID, key string) bool {
	n := p.nodes[nodeID]
	switch n.Type {
	case "start":
		_, ok := p.def.Input[key]
		return ok
	case "assign", "aggregate", "list_transform", "template":
		_, ok := n.Outputs[key]
		return ok
	case "mcp_tool":
		return key == "result"
	default:
		return false
	}
}

func matchesOutput(schema map[string]field, exprs map[string]expression) bool {
	for key, shape := range schema {
		if _, ok := exprs[key]; shape.Required && !ok {
			return false
		}
	}
	for key := range exprs {
		if _, ok := schema[key]; !ok {
			return false
		}
	}
	return true
}

// resolve 支持常量、对象成员路径与已编译的封闭类型化运算，
// 不求值任意表达式或进行隐式类型转换。
func resolve(exprs map[string]expression, pool map[string]map[string]any) (map[string]any, error) {
	values := make(map[string]any, len(exprs))
	for key, e := range exprs {
		v, err := evalExpression(e, pool, 0)
		if err != nil {
			return nil, err
		}
		values[key] = v
	}
	return values, nil
}
