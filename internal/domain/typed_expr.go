package domain

import (
	"encoding/json"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"
)

// valueType 表示编译期可判定的静态类型。空值表示动态结果或对象成员，
// 只能整体传递，禁止参与类型化运算，避免把未知 JSON 结构当成已验证标量。
type valueType string

const (
	typeString  valueType = "string"
	typeInteger valueType = "integer"
	typeNumber  valueType = "number"
	typeBoolean valueType = "boolean"
	typeObject  valueType = "object"
	typeArray   valueType = "array"
	typeUnknown valueType = ""
)

// 受限运算的静态与运行时边界：封存快照可容纳较大 JSON，但单个表达式的
// 嵌套、参数、常量、数值词法和结果体积必须更小，防止小图构造高开销求值树。
const (
	maxOpDepth   = 4
	maxOpArgs    = 8
	maxOpLiteral = 4096
	maxOpBudget  = 64 << 10
	maxNumToken  = 64
	maxExponent  = 64
)

// varKey 用节点与字段名组成静态类型表键；求值仍按原有变量路径查变量池。
func varKey(nodeID, key string) string { return nodeID + "\x00" + key }

// isNumeric 把 integer 与 number 归入数值族，比较与聚合可在两族间进行，
// 但不做字符串与数字之间的隐式转换。
func isNumeric(t valueType) bool { return t == typeInteger || t == typeNumber }

// comparableTypes 判断两个静态类型能否做等价或序关系比较。
// 仅允许同族数值、同类型字符串，以及等价运算中的布尔值。
func comparableTypes(a, b valueType, ordered bool) bool {
	if a == typeUnknown || b == typeUnknown {
		return false
	}
	if isNumeric(a) && isNumeric(b) {
		return true
	}
	if a != b {
		return false
	}
	return a == typeString || !ordered && a == typeBoolean
}

// checkOperation 在编译期推断运算结果类型，并拒绝未登记运算、越界参数或
// 类型不匹配组合；静态推断与运行时求值共用同一份封闭运算集合。
func checkOperation(name string, args []expression, depth int, vars map[string]valueType) (valueType, bool) {
	if depth > maxOpDepth || len(args) < 1 || len(args) > maxOpArgs {
		return typeUnknown, false
	}
	types := make([]valueType, 0, len(args))
	for _, arg := range args {
		t, ok := argType(arg, depth+1, vars)
		if !ok {
			return typeUnknown, false
		}
		types = append(types, t)
	}
	return checkOpTypes(name, types)
}

// checkOpTypes 集中登记每个运算的参数类型与结果类型。
// 数组聚合要求元素在运行时逐项为数值，静态类型只保证容器本身是数组。
func checkOpTypes(name string, types []valueType) (valueType, bool) {
	switch name {
	case "and", "or":
		if len(types) < 2 {
			return typeUnknown, false
		}
		for _, t := range types {
			if t != typeBoolean {
				return typeUnknown, false
			}
		}
		return typeBoolean, true
	case "not":
		if len(types) == 1 && types[0] == typeBoolean {
			return typeBoolean, true
		}
	case "eq", "ne", "lt", "le", "gt", "ge":
		ordered := name != "eq" && name != "ne"
		if len(types) == 2 && comparableTypes(types[0], types[1], ordered) {
			return typeBoolean, true
		}
	case "concat":
		for _, t := range types {
			if t != typeString {
				return typeUnknown, false
			}
		}
		return typeString, true
	case "length":
		if len(types) == 1 && (types[0] == typeString || types[0] == typeArray || types[0] == typeObject) {
			return typeInteger, true
		}
	case "count", "sum", "min", "max":
		if len(types) == 1 && types[0] == typeArray {
			if name == "count" {
				return typeInteger, true
			}
			return typeNumber, true
		}
	case "take":
		if len(types) == 2 && types[0] == typeArray && types[1] == typeInteger {
			return typeArray, true
		}
	case "reverse":
		if len(types) == 1 && types[0] == typeArray {
			return typeArray, true
		}
	}
	return typeUnknown, false
}

// argType 推断表达式静态类型。只有直接引用已声明字段才保留类型，
// 对象成员和动态结果降级为 unknown；这与运行时禁止隐式转换保持一致。
func argType(e expression, depth int, vars map[string]valueType) (valueType, bool) {
	if depth > maxOpDepth {
		return typeUnknown, false
	}
	if e.Op != "" {
		return checkOperation(e.Op, e.Args, depth, vars)
	}
	if len(e.Var) > 0 {
		if len(e.Var) != 2 {
			return typeUnknown, false
		}
		t, ok := vars[varKey(e.Var[0], e.Var[1])]
		return t, ok && t != typeUnknown
	}
	return literalType(e.Literal)
}

// literalType 只接受有限长度的 JSON 标量或容器字面量；null 没有静态类型，
// 不能作为类型化运算的实参，避免空值被当成布尔或数字参与比较。
func literalType(raw json.RawMessage) (valueType, bool) {
	if len(raw) == 0 || len(raw) > maxOpLiteral {
		return typeUnknown, false
	}
	var v any
	if decodeJSON(raw, &v) != nil || v == nil {
		return typeUnknown, false
	}
	switch n := v.(type) {
	case string:
		return typeString, true
	case bool:
		return typeBoolean, true
	case json.Number:
		if _, ok := parseRat(n); !ok {
			return typeUnknown, false
		}
		if strings.ContainsAny(string(n), ".eE") {
			return typeNumber, true
		}
		return typeInteger, true
	case map[string]any:
		return typeObject, true
	case []any:
		return typeArray, true
	default:
		return typeUnknown, false
	}
}

// validExpression 校验单一表达式的常量、变量路径或受限运算形式；
// 运算实参递归复用同一规则，确保所有引用都在必经节点且类型已声明。
func (p *Plan) validExpression(
	e expression, valid map[string]bool, vars map[string]valueType, depth int,
) bool {
	if depth > maxOpDepth {
		return false
	}
	forms := 0
	if len(e.Var) > 0 {
		forms++
	}
	if len(e.Literal) > 0 {
		forms++
	}
	if e.Op != "" || e.Args != nil {
		forms++
	}
	if forms != 1 {
		return false
	}
	if e.Op != "" {
		if len(e.Args) > maxOpArgs {
			return false
		}
		for _, arg := range e.Args {
			if !p.validExpression(arg, valid, vars, depth+1) {
				return false
			}
		}
		_, ok := checkOperation(e.Op, e.Args, depth, vars)
		return ok
	}
	if e.Args != nil {
		return false
	}
	if len(e.Var) == 0 {
		return true
	}
	return len(e.Var) >= 2 && valid[e.Var[0]] && p.hasValue(e.Var[0], e.Var[1])
}

// validOutputs 在候选路径核对所有可推断的结果类型，包括经赋值传递的运算结果。
// 正式路径继续仅检查字段名和必填项，未知类型仍由运行时输出 schema 校验。
func (p *Plan) validOutputs(
	schema map[string]field, exprs map[string]expression, vars map[string]valueType,
) bool {
	if !matchesOutput(schema, exprs) {
		return false
	}
	if !p.candidate {
		return true
	}
	for key, e := range exprs {
		t, ok := argType(e, 0, vars)
		if ok && !compatibleField(t, schema[key].Type) {
			return false
		}
	}
	return true
}

// compatibleField 判断运算结果静态类型能否写入声明字段。
// 整数结果可满足 number 字段，但带小数的 number 不能写入 integer 字段。
func compatibleField(got valueType, want string) bool {
	if got == typeInteger && want == "number" {
		return true
	}
	return string(got) == want
}

// recordTypes 把当前节点可提供的字段类型加入静态表，供后继节点校验。
// 动态结果登记为 unknown，避免后继把未验证结构当成类型化运算输入。
func (p *Plan) recordTypes(id string, n node, vars map[string]valueType) {
	switch n.Type {
	case "assign", "aggregate", "list_transform", "template":
		for key, e := range n.Outputs {
			t, ok := argType(e, 0, vars)
			if !ok {
				t = typeUnknown
			}
			vars[varKey(id, key)] = t
		}
	case "mcp_tool":
		vars[varKey(id, "result")] = typeUnknown
	}
}

// evalExpression 按已编译的形式求值；运算结果逐项做体积预算检查，
// 防止常量折叠或数组聚合在运行时突破局部状态上限。
func evalExpression(e expression, pool map[string]map[string]any, depth int) (any, error) {
	if depth > maxOpDepth {
		return nil, ErrInput
	}
	if e.Op != "" {
		if len(e.Var) != 0 || len(e.Literal) != 0 {
			return nil, ErrInput
		}
		return evalOperation(e.Op, e.Args, pool, depth)
	}
	if e.Args != nil || depth > 0 && len(e.Literal) > maxOpLiteral {
		return nil, ErrInput
	}
	if len(e.Var) == 0 {
		var v any
		if decodeJSON(e.Literal, &v) != nil {
			return nil, ErrInput
		}
		return v, nil
	}
	var v any = pool[e.Var[0]]
	for _, segment := range e.Var[1:] {
		obj, object := v.(map[string]any)
		next, exists := obj[segment]
		if !object || !exists {
			return nil, ErrInput
		}
		v = next
	}
	return v, nil
}

// evalOperation 先求出全部实参，再应用封闭运算并核对结果体积。
// 运行时的深度与参数上限与编译期一致，不接受绕过编译的调用。
func evalOperation(name string, exprs []expression, pool map[string]map[string]any, depth int) (any, error) {
	if depth >= maxOpDepth || len(exprs) == 0 || len(exprs) > maxOpArgs {
		return nil, ErrInput
	}
	args := make([]any, 0, len(exprs))
	// 在分配拼接结果和执行聚合前，共享预算限制所有实参的展开体积。
	budget := maxOpBudget
	for _, arg := range exprs {
		v, err := evalExpression(arg, pool, depth+1)
		if err != nil || !withinPayload(v, &budget) {
			return nil, ErrInput
		}
		args = append(args, v)
	}
	result, err := applyOperation(name, args)
	if err != nil {
		return nil, err
	}
	budget = maxOpBudget
	if !withinPayload(result, &budget) {
		return nil, ErrInput
	}
	raw, err := json.Marshal(result)
	if err != nil || len(raw) > maxOpBudget {
		return nil, ErrInput
	}
	return result, nil
}

// applyOperation 按封闭运算表执行严格类型求值；不做字符串与数字的隐式转换，
// 任何类型不符或未知运算都归类为 ErrInput，不对外暴露正文。
func applyOperation(name string, args []any) (any, error) {
	switch name {
	case "and", "or", "not":
		return applyLogic(name, args)
	case "eq", "ne", "lt", "le", "gt", "ge":
		return applyComparison(name, args)
	case "concat":
		return applyConcat(args)
	case "length", "count":
		return applyLength(name, args)
	case "sum", "min", "max":
		return applyAggregate(name, args)
	case "take", "reverse":
		return applyListTransform(name, args)
	default:
		return nil, ErrInput
	}
}

// applyLogic 对布尔实参求值，不短路跳过类型检查；
// and 要求全部为真，or 只要求任一为真，两者都不能掩盖非法实参。
func applyLogic(name string, args []any) (any, error) {
	if name == "not" && len(args) == 1 {
		v, ok := args[0].(bool)
		if !ok {
			return nil, ErrInput
		}
		return !v, nil
	}
	if name != "and" && name != "or" || len(args) < 2 {
		return nil, ErrInput
	}
	allTrue, anyTrue := true, false
	for _, arg := range args {
		v, ok := arg.(bool)
		if !ok {
			return nil, ErrInput
		}
		allTrue = allTrue && v
		anyTrue = anyTrue || v
	}
	if name == "and" {
		return allTrue, nil
	}
	return anyTrue, nil
}

// applyComparison 先按严格类型比较出序关系，再映射到六种比较运算。
func applyComparison(name string, args []any) (any, error) {
	if len(args) != 2 {
		return nil, ErrInput
	}
	if _, boolean := args[0].(bool); boolean && name != "eq" && name != "ne" {
		return nil, ErrInput
	}
	cmp, err := compareValues(args[0], args[1])
	if err != nil {
		return nil, err
	}
	switch name {
	case "eq":
		return cmp == 0, nil
	case "ne":
		return cmp != 0, nil
	case "lt":
		return cmp < 0, nil
	case "le":
		return cmp <= 0, nil
	case "gt":
		return cmp > 0, nil
	case "ge":
		return cmp >= 0, nil
	default:
		return nil, ErrInput
	}
}

// compareValues 对字符串按字典序、对 JSON 数字按精确有理数比较，
// 对其他类型组合一律拒绝；返回 -1/0/1 供全部比较运算复用。
func compareValues(a, b any) (int, error) {
	if x, ok := a.(string); ok {
		y, ok := b.(string)
		if !ok {
			return 0, ErrInput
		}
		return strings.Compare(x, y), nil
	}
	if _, ok := a.(bool); ok {
		if _, ok := b.(bool); ok {
			if a == b {
				return 0, nil
			}
			return -1, nil
		}
		return 0, ErrInput
	}
	ra, oka := parseRat(a)
	rb, okb := parseRat(b)
	if !oka || !okb {
		return 0, ErrInput
	}
	return ra.Cmp(rb), nil
}

// applyConcat 只对字符串求值，避免把数字或布尔静默格式化后拼接。
func applyConcat(args []any) (any, error) {
	var b strings.Builder
	for _, arg := range args {
		s, ok := arg.(string)
		if !ok {
			return nil, ErrInput
		}
		b.WriteString(s)
	}
	return b.String(), nil
}

// applyLength 按 UTF-8 字符数或元素个数计量；count 只接受数组，
// 与 length 的字符串/数组/对象含义区分，避免把对象键数误当成元素数。
func applyLength(name string, args []any) (any, error) {
	if len(args) != 1 {
		return nil, ErrInput
	}
	if name == "count" {
		items, ok := args[0].([]any)
		if !ok {
			return nil, ErrInput
		}
		return json.Number(strconv.Itoa(len(items))), nil
	}
	var n int
	switch v := args[0].(type) {
	case string:
		n = utf8.RuneCountInString(v)
	case []any:
		n = len(v)
	case map[string]any:
		n = len(v)
	default:
		return nil, ErrInput
	}
	return json.Number(strconv.Itoa(n)), nil
}

// validTransform 约束独立候选转换节点的顶层操作。嵌套实参仍由统一类型规则处理，
// 不允许借转换节点名称执行无关运算或接入外部资源。
func validTransform(n node) bool {
	if len(n.Inputs) != 0 || len(n.Outputs) == 0 {
		return false
	}
	for _, e := range n.Outputs {
		switch n.Type {
		case "aggregate":
			if e.Op != "count" && e.Op != "sum" && e.Op != "min" && e.Op != "max" {
				return false
			}
		case "list_transform":
			if e.Op != "take" && e.Op != "reverse" {
				return false
			}
		case "template":
			if e.Op != "concat" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// applyListTransform 仅执行有界的数组截取和反转；保留 JSON 元素原类型，
// 新建切片而非修改变量池中的原数组，保证兄弟节点和恢复前缀看到同一份原值。
func applyListTransform(name string, args []any) (any, error) {
	if name == "take" && len(args) != 2 || name == "reverse" && len(args) != 1 ||
		name != "take" && name != "reverse" {
		return nil, ErrInput
	}
	items, ok := args[0].([]any)
	if !ok {
		return nil, ErrInput
	}
	if name == "take" {
		n, ok := args[1].(json.Number)
		if !ok || !json.Valid([]byte(n)) {
			return nil, ErrInput
		}
		count, err := n.Int64()
		if err != nil || count < 0 || count > int64(len(items)) {
			return nil, ErrInput
		}
		result := make([]any, int(count))
		copy(result, items)
		return result, nil
	}
	result := make([]any, len(items))
	for i := range items {
		result[i] = items[len(items)-1-i]
	}
	return result, nil
}

// applyAggregate 只接受数值数组；元素逐个做精确有理数解析，
// 混合类型或非法数字立即拒绝，空数组仅允许 sum 返回零。
func applyAggregate(name string, args []any) (any, error) {
	if name != "sum" && name != "min" && name != "max" || len(args) != 1 {
		return nil, ErrInput
	}
	items, ok := args[0].([]any)
	if !ok || len(items) == 0 && name != "sum" {
		return nil, ErrInput
	}
	if name == "sum" {
		total := new(big.Rat)
		for _, item := range items {
			r, ok := parseRat(item)
			if !ok {
				return nil, ErrInput
			}
			total.Add(total, r)
		}
		return aggResult(total)
	}
	best, ok := parseRat(items[0])
	if !ok {
		return nil, ErrInput
	}
	for _, item := range items[1:] {
		r, ok := parseRat(item)
		if !ok {
			return nil, ErrInput
		}
		if name == "min" && r.Cmp(best) < 0 || name == "max" && r.Cmp(best) > 0 {
			best = r
		}
	}
	return aggResult(best)
}

// aggResult 把精确有理数还原为 JSON 数字文本；无法有限十进制表示时拒绝。
func aggResult(r *big.Rat) (any, error) {
	text, ok := decimalText(r)
	if !ok {
		return nil, ErrInput
	}
	return json.Number(text), nil
}

// parseRat 在分配大整数之前限制指数绝对值；短词法如 1e99999999 也可能耗尽内存。
// 只接受 JSON 数字，不接受 big.Rat 额外支持的分数或非十进制表示。
func parseRat(v any) (*big.Rat, bool) {
	n, ok := v.(json.Number)
	if !ok || len(n) > maxNumToken || !json.Valid([]byte(n)) {
		return nil, false
	}
	if i := strings.IndexAny(string(n), "eE"); i >= 0 {
		exponent, err := strconv.Atoi(string(n)[i+1:])
		if err != nil || exponent < -maxExponent || exponent > maxExponent {
			return nil, false
		}
	}
	r, ok := new(big.Rat).SetString(string(n))
	return r, ok
}

// decimalText 把有限十进制有理数还原为 JSON 数字文本。
// 输入都是有限小数，其和与极值分母只含 2 和 5，故一定能精确表示。
func decimalText(r *big.Rat) (string, bool) {
	if r.IsInt() {
		return r.Num().String(), true
	}
	denom := new(big.Int).Set(r.Denom())
	two, five, one := big.NewInt(2), big.NewInt(5), big.NewInt(1)
	twos, fives := 0, 0
	for denom.Cmp(one) > 0 {
		mod := new(big.Int)
		if mod.Mod(denom, two).Sign() == 0 {
			denom.Div(denom, two)
			twos++
		} else if mod.Mod(denom, five).Sign() == 0 {
			denom.Div(denom, five)
			fives++
		} else {
			return "", false
		}
	}
	scale := twos
	if fives > scale {
		scale = fives
	}
	num := new(big.Int).Mul(r.Num(), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil))
	num.Div(num, r.Denom())
	neg := num.Sign() < 0
	digits := new(big.Int).Abs(num).String()
	if len(digits) <= scale {
		digits = strings.Repeat("0", scale+1-len(digits)) + digits
	}
	text := digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	if neg {
		return "-" + text, true
	}
	return text, true
}
