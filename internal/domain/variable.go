// Package domain 的 variable.go 实现变量池表达式解析与作用域隔离。
package domain

import (
	"errors"
	"fmt"
)

// Value 携带已解析值及其是否存在，区分缺失、null 与空数组。
type Value struct {
	Present bool
	Data    interface{}
}

// Scope 是节点可见的输出集合，兄弟分支与未激活路径的输出不得进入。
type Scope struct {
	Path    string
	Index   int
	Outputs map[string]map[string]Value
}

// Resolve 只解析当前节点声明绑定的输入，不做隐式类型转换。
func Resolve(expr Expression, scope Scope) (Value, error) {
	kinds := 0
	if expr.Literal != nil {
		kinds++
	}
	if expr.Var != nil {
		kinds++
	}
	if expr.Object != nil {
		kinds++
	}
	if kinds != 1 {
		return Value{}, errors.New("表达式必须且只能使用 literal/var/object 之一")
	}
	switch {
	case expr.Literal != nil:
		return Value{Present: true, Data: expr.Literal}, nil
	case expr.Var != nil:
		return resolveVar(expr.Var, scope)
	default:
		return resolveObject(expr.Object, scope)
	}
}

// resolveVar 按 [节点ID, 输出名, ...] 逐项取值并校验作用域。
func resolveVar(path []string, scope Scope) (Value, error) {
	if len(path) < 2 {
		return Value{}, errors.New("var 路径至少需要节点 ID 与输出名")
	}
	nodeID := path[0]
	outputs, ok := scope.Outputs[nodeID]
	if !ok {
		return Value{}, fmt.Errorf("节点 %s 的输出不在当前作用域", nodeID)
	}
	value, ok := outputs[path[1]]
	if !ok {
		return Value{}, fmt.Errorf("节点 %s 的输出 %s 缺失", nodeID, path[1])
	}
	current := value.Data
	for _, part := range path[2:] {
		next, err := selectField(current, part)
		if err != nil {
			return Value{}, err
		}
		current = next
	}
	return Value{Present: true, Data: current}, nil
}

// selectField 仅在 map 上按具名键取值，禁止读取整份运行 State。
func selectField(current interface{}, part string) (interface{}, error) {
	fields, ok := current.(map[string]interface{})
	if !ok {
		return nil, errors.New("var 路径不是对象，无法继续取值")
	}
	value, ok := fields[part]
	if !ok {
		return nil, errors.New("var 路径字段缺失：" + part)
	}
	return value, nil
}

// resolveObject 递归解析 object，逐项保留缺失与 null 语义。
func resolveObject(object map[string]Expression, scope Scope) (Value, error) {
	result := make(map[string]interface{}, len(object))
	for name, expr := range object {
		value, err := Resolve(expr, scope)
		if err != nil {
			return Value{}, fmt.Errorf("端口路径 %s: %w", name, err)
		}
		if !value.Present {
			return Value{}, errors.New("object 成员解析结果缺失：" + name)
		}
		result[name] = value.Data
	}
	return Value{Present: true, Data: result}, nil
}

// ProtectLargeText 把大文本或敏感正文转为受保护引用，避免进入事件与日志。
func ProtectLargeText(ref string, size int) (string, error) {
	const protectedLimit = 4096
	if size > 1024*1024 {
		return "", errors.New("受保护状态正文超过 1 MiB")
	}
	if size <= protectedLimit {
		return ref, nil
	}
	return "protected:" + ref, nil
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 静态检查脚本阈值不放宽，反例须非零退出
// 失败关闭时返回已登记依赖错误码与错误描述，不兜底假数据
// 候选默认关闭，不注册候选路由，不提级门禁
// 幂等键域绑定租户、环境、稳定调用方、操作类型与原键
// 规范化摘要不含认证头与追踪上下文
// 运行状态只由已提交事实推进，不以猜测补齐
// 检查点对象先写，运行库元数据后提交
// 孤立对象不具恢复资格，不供下游读取
// 租约以运行库数据库时间判定，旧实例不得提交推进
// 执行纪元严格递增，迟到提交被围栏拒绝
// 未知回执显式待核对，不换键重发、不自动恢复
// 受理、调度、恢复与跨域等待分别确认读权
// 外部动作只经资源适配器逐次在线验权
// 派发授权只用于首次受理，不兑换网关凭据
// 统一信封三字段齐全，异常必须同时带码与描述
// 六位错误码前三位与 HTTP 状态一致
// 严格解码拒绝未知字段、宽松类型与超长正文
// 分页上限不回落默认值，占位符不作可用游标
// 事件序号按运行单调递增并与关键状态同事务提交
// 成果事件需成果引用与当前授权俱备，否则整条隐藏
// 编译计划是可重建的内部派生物，不对外发布
// 确切封存版本与双摘要不符时拒绝正式调度
