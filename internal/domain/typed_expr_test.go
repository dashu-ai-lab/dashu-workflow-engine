package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// typedCompile 用固定摘要编译测试定义，隔离出领域编译与静态类型校验。
func typedCompile(def string) (*Plan, error) {
	return compileFixture(def, true)
}

func compileFixture(def string, candidate bool) (*Plan, error) {
	v := Version{WorkflowID: "flow", VersionID: "v1", Purpose: "RELEASE_CANDIDATE",
		Definition: json.RawMessage(def), Manifest: json.RawMessage(`[]`)}
	d, err := CanonicalDigest(v.Definition)
	if err != nil {
		return nil, err
	}
	m, err := CanonicalDigest(v.Manifest)
	if err != nil {
		return nil, err
	}
	b := Binding{WorkflowID: "flow", VersionID: "v1", DefinitionDigest: d, ManifestDigest: m}
	if candidate {
		return compile(v, b, "RELEASE", true)
	}
	return Compile(v, b, "RELEASE")
}

// typedDef 组合最小合法图的输入、输出、节点与边，避免测试重复样板。
func typedDef(inputs, outputs, nodes, edges string) string {
	return `{"schema_version":"1.0","workflow_id":"flow","inputs":` + inputs +
		`,"outputs":` + outputs + `,"policy":{},"nodes":` + nodes +
		`,"edges":` + edges + `}`
}

const (
	typedStart  = `{"id":"start","type":"start","node_version":"1"}`
	typedEnd    = `{"id":"end","type":"end","node_version":"1"}`
	typedBaseIn = `{"n":{"type":"integer"},"s":{"type":"string"},"a":{"type":"array"},` +
		`"b":{"type":"boolean"},"obj":{"type":"object"}}`
	typedBaseOut  = `{"total":{"type":"number"},"ok":{"type":"boolean"},"label":{"type":"string"}}`
	typedBaseEdge = `[{"source":"start","target":"a1"},{"source":"a1","target":"end"}]`
)

type typedEvaluationCase struct {
	name    string
	assign  string
	input   map[string]any
	want    string
	wantErr error
}

func typedEvaluationCases() []typedEvaluationCase {
	return []typedEvaluationCase{
		{
			name: "字符串拼接与长度",
			assign: `{"label":{"op":"concat","args":[{"var":["start","s"]},{"literal":"-ok"}]},` +
				`"total":{"op":"length","args":[{"var":["start","s"]}]}}`,
			input: map[string]any{"s": "你好"},
			want:  `{"label":"你好-ok","total":2}`,
		},
		{
			name:   "大整数精确求和",
			assign: `{"total":{"op":"sum","args":[{"var":["start","a"]}]}}`,
			input: map[string]any{"a": []any{
				json.Number("9007199254740993"), json.Number("7")}},
			want: `{"total":9007199254741000}`,
		},
		{
			name:   "小数精确求和",
			assign: `{"total":{"op":"sum","args":[{"var":["start","a"]}]}}`,
			input: map[string]any{"a": []any{
				json.Number("0.1"), json.Number("0.2")}},
			want: `{"total":0.3}`,
		},
		{
			name:   "数值极值",
			assign: `{"total":{"op":"max","args":[{"var":["start","a"]}]}}`,
			input: map[string]any{"a": []any{
				json.Number("-3.5"), json.Number("2"), json.Number("1.25")}},
			want: `{"total":2}`,
		},
		{
			name: "数组计数与数值等价",
			assign: `{"ok":{"op":"eq","args":[{"op":"count","args":[{"var":["start","a"]}]},
				{"literal":2}]}}`,
			input: map[string]any{"a": []any{json.Number("1"), json.Number("2")}},
			want:  `{"ok":true}`,
		},
		{
			name:   "数值词法不等价仍相等",
			assign: `{"ok":{"op":"eq","args":[{"literal":1},{"literal":1.0}]}}`,
			input:  map[string]any{},
			want:   `{"ok":true}`,
		},
		{
			name: "逻辑运算嵌套",
			assign: `{"ok":{"op":"and","args":[{"var":["start","b"]},
				{"op":"not","args":[{"op":"lt","args":[{"var":["start","n"]},{"literal":10}]}]}]}}`,
			input: map[string]any{"b": true, "n": json.Number("12")},
			want:  `{"ok":true}`,
		},
		{
			name:   "字符串序比较",
			assign: `{"ok":{"op":"ge","args":[{"var":["start","s"]},{"literal":"beta"}]}}`,
			input:  map[string]any{"s": "gamma"},
			want:   `{"ok":true}`,
		},
		{
			name:    "混合数组在运行时拒绝",
			assign:  `{"total":{"op":"sum","args":[{"var":["start","a"]}]}}`,
			input:   map[string]any{"a": []any{json.Number("1"), "x"}},
			wantErr: ErrInput,
		},
		{
			name:    "空数组求极值拒绝",
			assign:  `{"total":{"op":"min","args":[{"var":["start","a"]}]}}`,
			input:   map[string]any{"a": []any{}},
			wantErr: ErrInput,
		},
	}
}

// TestTypedExpressionsEvaluate 覆盖受限运算的求值精度、类型与静态类型派生。
func TestTypedExpressionsEvaluate(t *testing.T) {
	for _, tc := range typedEvaluationCases() {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"a1","type":"assign","node_version":"1","outputs":` +
				tc.assign + `},` + typedEnd + `]`
			p, err := typedCompile(typedDef(typedBaseIn, typedBaseOut, nodes, typedBaseEdge))
			if err != nil {
				t.Fatalf("编译应通过：%v", err)
			}
			input, err := p.CheckInput(mustJSON(t, tc.input))
			if err != nil {
				t.Fatalf("输入应合法：%v", err)
			}
			pool := map[string]map[string]any{p.StartID(): input}
			got, _, err := p.EvaluateLocal("a1", pool)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("求值错误 = %v，期望 %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			raw, err := json.Marshal(got)
			if err != nil || string(raw) != tc.want {
				t.Fatalf("结果 = %s（err=%v），期望 %s", raw, err, tc.want)
			}
		})
	}
}

// TestTypedExpressionsCompileRejection 覆盖类型、作用域、体积与封闭运算的编译拒绝。
func TestTypedExpressionsCompileRejection(t *testing.T) {
	deep := `{"literal":1}`
	for i := 0; i <= maxOpDepth; i++ {
		deep = fmt.Sprintf(`{"op":"not","args":[%s]}`, deep)
	}
	tooMany := `{"op":"and","args":[` + strings.Repeat(`{"literal":true},`, maxOpArgs) +
		`{"literal":true}]}`
	bigLiteral := `{"literal":"` + strings.Repeat("x", maxOpLiteral+1) + `"}`
	for _, tc := range []struct {
		name   string
		inputs string
		edges  string
		assign string
	}{
		{"未知运算", typedBaseIn, typedBaseEdge, `{"ok":{"op":"eval","args":[{"literal":1}]}}`},
		{"参数数量不符", typedBaseIn, typedBaseEdge, `{"ok":{"op":"not","args":[]}}`},
		{"字符串拼接整数", typedBaseIn, typedBaseEdge,
			`{"label":{"op":"concat","args":[{"var":["start","n"]}]}}`},
		{"布尔运算读字符串", typedBaseIn, typedBaseEdge,
			`{"ok":{"op":"and","args":[{"var":["start","s"]},{"literal":true}]}}`},
		{"序比较读布尔", typedBaseIn, typedBaseEdge,
			`{"ok":{"op":"lt","args":[{"var":["start","b"]},{"literal":true}]}}`},
		{"运算实参为null", typedBaseIn, typedBaseEdge,
			`{"ok":{"op":"eq","args":[{"literal":null},{"literal":1}]}}`},
		{"嵌套超过上限", typedBaseIn, typedBaseEdge, `{"ok":` + deep + `}`},
		{"参数超过上限", typedBaseIn, typedBaseEdge, `{"ok":` + tooMany + `}`},
		{"常量超过上限", typedBaseIn, typedBaseEdge, `{"ok":{"op":"eq","args":[` + bigLiteral +
			`,{"literal":"a"}]}}`},
		{"变量与运算并存", typedBaseIn, typedBaseEdge,
			`{"ok":{"var":["start","b"],"op":"not","args":[{"literal":true}]}}`},
		{"对象成员无静态类型", typedBaseIn, typedBaseEdge,
			`{"ok":{"op":"eq","args":[{"var":["start","obj","k"]},{"literal":1}]}}`},
		{"引用不存在节点", typedBaseIn, typedBaseEdge,
			`{"ok":{"op":"eq","args":[{"var":["ghost","k"]},{"literal":1}]}}`},
		{"引用未声明字段", typedBaseIn, typedBaseEdge,
			`{"ok":{"op":"eq","args":[{"var":["start","missing"]},{"literal":1}]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"a1","type":"assign","node_version":"1","outputs":` +
				tc.assign + `},` + typedEnd + `]`
			_, err := typedCompile(typedDef(tc.inputs, typedBaseOut, nodes, tc.edges))
			if !errors.Is(err, ErrDefinition) {
				t.Fatalf("应拒绝编译，实际错误 = %v", err)
			}
		})
	}
}

// TestTypedExpressionOutputType 验证运算结果与结束节点声明字段的静态类型匹配。
func TestTypedExpressionOutputType(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outputs string
		endOut  string
		ok      bool
	}{
		{
			name:    "整数结果写入number字段",
			outputs: `{"total":{"type":"number"}}`,
			endOut:  `{"total":{"op":"count","args":[{"var":["start","a"]}]}}`,
			ok:      true,
		},
		{
			name:    "小数结果写入integer字段被拒绝",
			outputs: `{"total":{"type":"integer"}}`,
			endOut:  `{"total":{"op":"sum","args":[{"var":["start","a"]}]}}`,
			ok:      false,
		},
		{
			name:    "布尔结果写入字符串字段被拒绝",
			outputs: `{"label":{"type":"string"}}`,
			endOut:  `{"label":{"op":"eq","args":[{"literal":1},{"literal":1}]}}`,
			ok:      false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := `{"a":{"type":"array"}}`
			nodes := `[` + typedStart + `,{"id":"end","type":"end","node_version":"1","outputs":` +
				tc.endOut + `}]`
			edges := `[{"source":"start","target":"end"}]`
			_, err := typedCompile(typedDef(inputs, tc.outputs, nodes, edges))
			if tc.ok && err != nil {
				t.Fatalf("应通过编译：%v", err)
			}
			if !tc.ok && !errors.Is(err, ErrDefinition) {
				t.Fatalf("应拒绝编译，实际 = %v", err)
			}
		})
	}
}

// TestTypedExpressionsBranchScope 验证条件汇合后只接受必经分支的静态类型与变量。
func TestTypedExpressionsBranchScope(t *testing.T) {
	inputs := `{"flag":{"type":"boolean"},"n":{"type":"integer"}}`
	outputs := `{"label":{"type":"string"}}`
	cond := `{"condition":{"op":"and","args":[{"var":["start","flag"]},
		{"op":"gt","args":[{"var":["start","n"]},{"literal":0}]}]}}`
	left := `{"id":"left","type":"assign","node_version":"1",` +
		`"outputs":{"v":{"op":"concat","args":[{"literal":"L"},{"literal":"1"}]}}}`
	right := `{"id":"right","type":"assign","node_version":"1",` +
		`"outputs":{"v":{"op":"concat","args":[{"literal":"R"},{"literal":"2"}]}}}`
	edges := `[{"source":"start","target":"cond"},` +
		`{"source":"cond","target":"left","source_port":"true"},` +
		`{"source":"cond","target":"right","source_port":"false"},` +
		`{"source":"left","target":"end"},{"source":"right","target":"end"}]`
	for _, tc := range []struct {
		name string
		end  string
	}{
		{
			name: "汇合节点普通引用单侧分支被拒绝",
			end:  `{"id":"end","type":"end","node_version":"1","outputs":{"label":{"var":["left","v"]}}}`,
		},
		{
			name: "汇合节点运算引用单侧分支被拒绝",
			end: `{"id":"end","type":"end","node_version":"1",` +
				`"outputs":{"label":{"op":"concat","args":[{"var":["left","v"]}]}}}`,
		},
		{
			name: "汇合节点运算引用布尔入口被拒绝",
			end: `{"id":"end","type":"end","node_version":"1",` +
				`"outputs":{"label":{"op":"concat","args":[{"var":["start","flag"]}]}}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"cond","type":"if_else","node_version":"1","inputs":` +
				cond + `},` + left + `,` + right + `,` + tc.end + `]`
			_, err := typedCompile(typedDef(inputs, outputs, nodes, edges))
			if !errors.Is(err, ErrDefinition) {
				t.Fatalf("应拒绝跨分支或类型不符引用，实际 = %v", err)
			}
		})
	}
	// 条件节点可基于受支持运算选路，且跳过分支不进入变量池。
	endOK := `{"id":"end","type":"end","node_version":"1",` +
		`"outputs":{"label":{"op":"concat","args":[{"literal":"done"},{"literal":"!"}]}}}`
	nodes := `[` + typedStart + `,{"id":"cond","type":"if_else","node_version":"1","inputs":` +
		cond + `},` + left + `,` + right + `,` + endOK + `]`
	p, err := typedCompile(typedDef(inputs, outputs, nodes, edges))
	if err != nil {
		t.Fatalf("合法条件图应通过编译：%v", err)
	}
	input, err := p.CheckInput(json.RawMessage(`{"flag":true,"n":3}`))
	if err != nil {
		t.Fatal(err)
	}
	pool := map[string]map[string]any{p.StartID(): input}
	_, port, err := p.EvaluateLocal("cond", pool)
	if err != nil || port != "true" {
		t.Fatalf("条件选路 = %q，错误 = %v", port, err)
	}
	pool["cond"] = map[string]any{}
	values, _, err := p.EvaluateLocal("end", pool)
	if err != nil || values["label"] != "done!" {
		t.Fatalf("结束节点输出 = %v，错误 = %v", values, err)
	}
}

// TestTypedExpressionRuntimeSize 验证运算结果体积上限与运行时数值词法限制。
func TestTypedExpressionRuntimeSize(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field string
		op    string
		input map[string]any
	}{
		{
			name:  "拼接结果超过局部预算",
			field: "label",
			op:    `{"op":"concat","args":[{"var":["start","s"]},{"var":["start","s"]}]}`,
			input: map[string]any{"s": strings.Repeat("a", maxOpBudget)},
		},
		{
			name:  "数值词法超过上限",
			field: "total",
			op:    `{"op":"sum","args":[{"var":["start","a"]}]}`,
			input: map[string]any{"a": []any{
				json.Number("1"), json.Number(strings.Repeat("9", maxNumToken+1))}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := `{"s":{"type":"string"},"a":{"type":"array"}}`
			outputs := `{"label":{"type":"string"},"total":{"type":"number"}}`
			assign := `{"` + tc.field + `":` + tc.op + `}`
			nodes := `[` + typedStart + `,{"id":"a1","type":"assign","node_version":"1","outputs":` +
				assign + `},` + typedEnd + `]`
			p, err := typedCompile(typedDef(inputs, outputs, nodes, typedBaseEdge))
			if err != nil {
				t.Fatalf("编译应通过：%v", err)
			}
			input, err := p.CheckInput(mustJSON(t, tc.input))
			if err != nil {
				t.Fatal(err)
			}
			pool := map[string]map[string]any{p.StartID(): input}
			if _, _, err := p.EvaluateLocal("a1", pool); !errors.Is(err, ErrInput) {
				t.Fatalf("应因体积或词法超限拒绝，实际 = %v", err)
			}
		})
	}
}

// TestTypedExpressionDirectEvalBounds 验证绕过编译直接求值时仍有深度与参数上限。
func TestTypedExpressionDirectEvalBounds(t *testing.T) {
	deep := expression{Literal: json.RawMessage(`1`)}
	for i := 0; i <= maxOpDepth; i++ {
		deep = expression{Op: "not", Args: []expression{deep}}
	}
	tooMany := make([]expression, maxOpArgs+1)
	for i := range tooMany {
		tooMany[i] = expression{Literal: json.RawMessage(`true`)}
	}
	for _, tc := range []struct {
		name string
		expr expression
	}{
		{"嵌套超过上限", deep},
		{"参数超过上限", expression{Op: "and", Args: tooMany}},
		{"未知运算", expression{Op: "eval", Args: []expression{{Literal: json.RawMessage(`1`)}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := evalExpression(tc.expr, nil, 0); !errors.Is(err, ErrInput) {
				t.Fatalf("应拒绝直接求值，实际 = %v", err)
			}
		})
	}
}

// 正式入口对候选能力失败关闭，不能凭节点名称或空字段绕过能力审核。
func TestCandidateCompileGate(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  string
		out  string
		ok   bool
	}{
		{"原始赋值", "assign", `{"v":{"literal":1}}`, true},
		{"高级赋值", "assign", `{"v":{"op":"count","args":[{"literal":[]}]}}`, false},
		{"空运算", "assign", `{"v":{"literal":1,"op":""}}`, false},
		{"null运算", "assign", `{"v":{"literal":1,"OP":null}}`, false},
		{"null参数", "assign", `{"v":{"literal":1,"args":null}}`, false},
		{"聚合节点", "aggregate", `{"v":{"op":"sum","args":[{"literal":[]}]}}`, false},
		{"列表节点", "list_transform", `{"v":{"op":"reverse","args":[{"literal":[]}]}}`, false},
		{"模板节点", "template", `{"v":{"op":"concat","args":[{"literal":"a"}]}}`, false},
		{"循环节点", "loop", `{}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"a1","type":"` + tc.typ +
				`","node_version":"1","outputs":` + tc.out + `},` + typedEnd + `]`
			_, err := compileFixture(typedDef(`{}`, `{}`, nodes, typedBaseEdge), false)
			if tc.ok && err != nil || !tc.ok && !errors.Is(err, ErrDefinition) {
				t.Fatalf("正式入口判定错误：%v", err)
			}
		})
	}
}

func TestBooleanAndNumericBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   string
		args []any
		want any
	}{
		{"或全真", "or", []any{true, true}, true},
		{"或全假", "or", []any{false, false}, false},
		{"或混合", "or", []any{false, true}, true},
		{"与混合", "and", []any{false, true}, false},
		{"非法实参不短路", "or", []any{true, nil}, nil},
		{"布尔不做序比较", "lt", []any{false, true}, nil},
		{"精确指数比较", "eq", []any{json.Number("1e-64"), json.Number("10e-65")}, nil},
		{"指数边界", "eq", []any{json.Number("1e64"), json.Number("1E+64")}, true},
		{"正指数超限", "eq", []any{json.Number("1e100000000"), json.Number("1")}, nil},
		{"负指数超限", "eq", []any{json.Number("1e-100000000"), json.Number("1")}, nil},
		{"非JSON数字", "eq", []any{json.Number("1/2"), json.Number("0.5")}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := applyOperation(tc.op, tc.args)
			if tc.want == nil {
				if !errors.Is(err, ErrInput) {
					t.Fatalf("期望拒绝：%v", err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("结果 %v，错误 %v，期望 %v", got, err, tc.want)
			}
		})
	}
}

func TestCandidateTransforms(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  string
		expr string
		want string
	}{
		{"聚合精确小数", "aggregate", `{"op":"sum","args":[{"literal":[-0.1,0.03]}]}`, `-0.07`},
		{"取前两项", "list_transform", `{"op":"take","args":[{"var":["start","a"]},{"literal":2}]}`,
			`[9007199254740993,"x"]`},
		{"反转保真", "list_transform", `{"op":"reverse","args":[{"var":["start","a"]}]}`,
			`[null,"x",9007199254740993]`},
		{"空反转", "list_transform", `{"op":"reverse","args":[{"literal":[]}]}`, `[]`},
		{"零长度", "list_transform", `{"op":"take","args":[{"var":["start","a"]},{"literal":0}]}`, `[]`},
		{"模板纯拼接", "template", `{"op":"concat","args":[{"literal":"{{x}}"},{"literal":"!"}]}`,
			`"{{x}}!"`},
		{"超出长度", "list_transform", `{"op":"take","args":[{"var":["start","a"]},{"literal":4}]}`, ``},
		{"负索引", "list_transform", `{"op":"take","args":[{"var":["start","a"]},{"literal":-1}]}`, ``},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"a1","type":"` + tc.typ +
				`","node_version":"1","outputs":{"v":` + tc.expr + `}},` + typedEnd + `]`
			p, err := typedCompile(typedDef(`{"a":{"type":"array"}}`, `{}`, nodes, typedBaseEdge))
			if err != nil {
				t.Fatal(err)
			}
			input, err := p.CheckInput(json.RawMessage(`{"a":[9007199254740993,"x",null]}`))
			if err != nil {
				t.Fatal(err)
			}
			pool := map[string]map[string]any{p.StartID(): input}
			got, _, err := p.EvaluateLocal("a1", pool)
			if tc.want == "" {
				if !errors.Is(err, ErrInput) {
					t.Fatalf("越界应拒绝：%v", err)
				}
				return
			}
			if err != nil || string(mustJSON(t, got["v"])) != tc.want {
				t.Fatalf("结果 %v，错误 %v，期望 %s", got, err, tc.want)
			}
			if string(mustJSON(t, input["a"])) != `[9007199254740993,"x",null]` {
				t.Fatal("转换改写了源数组")
			}
		})
	}
}

func TestCandidateTransformRejection(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  string
		expr string
	}{
		{"聚合不能拼接", "aggregate", `{"op":"concat","args":[{"literal":"a"}]}`},
		{"列表整数索引不能是小数", "list_transform",
			`{"op":"take","args":[{"literal":[]},{"literal":1.0}]}`},
		{"模板不能隐式转数字", "template", `{"op":"concat","args":[{"literal":1}]}`},
		{"模板不能直接读取其他路径", "template", `{"var":["other","v"]}`},
		{"超限指数常量", "assign", `{"op":"eq","args":[{"literal":1e99999999},{"literal":1}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"a1","type":"` + tc.typ +
				`","node_version":"1","outputs":{"v":` + tc.expr + `}},` + typedEnd + `]`
			_, err := typedCompile(typedDef(`{}`, `{}`, nodes, typedBaseEdge))
			if !errors.Is(err, ErrDefinition) {
				t.Fatalf("应拒绝候选定义：%v", err)
			}
		})
	}
}

func TestCandidatePropagatedType(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  string
		ok   bool
	}{
		{"结果数组与输出一致", "array", true},
		{"结果数组不得隐式转字符串", "string", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"a1","type":"list_transform","node_version":"1",` +
				`"outputs":{"v":{"op":"reverse","args":[{"literal":[1,2]}]}}},` +
				`{"id":"end","type":"end","node_version":"1","outputs":{"v":{"var":["a1","v"]}}}]`
			p, err := typedCompile(typedDef(`{}`, `{"v":{"type":"`+tc.typ+`"}}`, nodes, typedBaseEdge))
			if !tc.ok {
				if !errors.Is(err, ErrDefinition) {
					t.Fatalf("应拒绝结果类型错配：%v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			pool := map[string]map[string]any{p.StartID(): {}}
			pool["a1"], _, err = p.EvaluateLocal("a1", pool)
			if err != nil {
				t.Fatal(err)
			}
			got, _, err := p.EvaluateLocal("end", pool)
			if err != nil || string(mustJSON(t, got)) != `{"v":[2,1]}` {
				t.Fatalf("结束节点结果 %v，错误 %v", got, err)
			}
		})
	}
}

func TestCandidateConditionTypeAndMCP(t *testing.T) {
	for _, tc := range []struct {
		name string
		expr string
		ok   bool
	}{
		{"布尔运算", `{"op":"or","args":[{"literal":false},{"literal":true}]}`, true},
		{"字符串条件", `{"op":"concat","args":[{"literal":"true"}]}`, false},
		{"数字条件", `{"literal":1}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"cond","type":"if_else","node_version":"1",` +
				`"inputs":{"condition":` + tc.expr + `}},` + typedEnd + `]`
			edges := `[{"source":"start","target":"cond"},` +
				`{"source":"cond","target":"end","source_port":"true"},` +
				`{"source":"cond","target":"end","source_port":"false"}]`
			_, err := typedCompile(typedDef(`{}`, `{}`, nodes, edges))
			if tc.ok && err != nil || !tc.ok && !errors.Is(err, ErrDefinition) {
				t.Fatalf("条件类型判定错误：%v", err)
			}
		})
	}
	for _, candidate := range []bool{false, true} {
		t.Run(fmt.Sprint("MCP候选开关", candidate), func(t *testing.T) {
			n := node{Type: "mcp_tool",
				Resource: &ResourceRef{ResourceID: "tool", Version: "v1", Action: "read"},
				Inputs: map[string]expression{"value": {Op: "concat", Args: []expression{
					{Literal: json.RawMessage(`"x"`)},
				}}}}
			if validNode(n, candidate) {
				t.Fatal("MCP 不得借用候选表达式")
			}
		})
	}
}

func TestCandidateBudgetsAndMissingInput(t *testing.T) {
	for _, tc := range []struct {
		name  string
		out   string
		input string
	}{
		{"条件比较也限制实参", `{"v":{"op":"length","args":[{"var":["start","s"]}]}}`,
			strings.Repeat("x", maxOpBudget)},
		{"单个合法输出不能组合超限", `{"a":{"op":"concat","args":[{"var":["start","s"]}]},` +
			`"b":{"op":"concat","args":[{"var":["start","s"]}]}}`, strings.Repeat("x", maxOpBudget/8)},
		{"缺失输入不能当成空字符串", `{"v":{"op":"concat","args":[{"var":["start","s"]}]}}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := `[` + typedStart + `,{"id":"a1","type":"assign","node_version":"1","outputs":` +
				tc.out + `},` + typedEnd + `]`
			p, err := typedCompile(typedDef(`{"s":{"type":"string"}}`, `{}`, nodes, typedBaseEdge))
			if err != nil {
				t.Fatal(err)
			}
			input := map[string]any{}
			if tc.input != "" {
				input["s"] = tc.input
			}
			pool := map[string]map[string]any{p.StartID(): input}
			if _, _, err := p.EvaluateLocal("a1", pool); !errors.Is(err, ErrInput) {
				t.Fatalf("应拒绝不合法输入或展开：%v", err)
			}
		})
	}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
