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
func (p *Plan) checkReferences() error {
	dominators := map[string]map[string]bool{}
	for _, id := range p.order {
		ancestors := guaranteed(p.in[id], dominators)
		n := p.nodes[id]
		if !p.validExpressions(n.Inputs, ancestors) || !p.validExpressions(n.Outputs, ancestors) {
			return ErrDefinition
		}
		if n.Type == "end" && !matchesOutput(p.def.Output, n.Outputs) {
			return ErrDefinition
		}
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

func (p *Plan) validExpressions(exprs map[string]expression, valid map[string]bool) bool {
	for k, e := range exprs {
		if !isRef(k) || (len(e.Var) > 0) == (len(e.Literal) > 0) {
			return false
		}
		if len(e.Var) == 0 {
			continue
		}
		if len(e.Var) < 2 || !valid[e.Var[0]] || !p.hasValue(e.Var[0], e.Var[1]) {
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
	case "assign":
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

// resolve 支持常量和对象成员路径，不求值任意表达式或进行隐式类型转换。
func resolve(exprs map[string]expression, pool map[string]map[string]any) (map[string]any, error) {
	values := make(map[string]any, len(exprs))
	for key, e := range exprs {
		var v any
		if len(e.Var) == 0 {
			if decodeJSON(e.Literal, &v) != nil {
				return nil, ErrInput
			}
		} else {
			v = pool[e.Var[0]]
			for _, segment := range e.Var[1:] {
				obj, object := v.(map[string]any)
				next, exists := obj[segment]
				if !object || !exists {
					return nil, ErrInput
				}
				v = next
			}
		}
		values[key] = v
	}
	return values, nil
}
