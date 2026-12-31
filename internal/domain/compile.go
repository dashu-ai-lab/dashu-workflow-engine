package domain

import (
	"encoding/json"
	"strings"
)

const maxNodes = 128

type field struct {
	Type     string `json:"type"`
	Required bool   `json:"required"`
	Nullable bool   `json:"nullable"`
}

// expression 只接受常量、变量路径或受限类型化运算三者之一；
// 运算在编译时由静态类型表核对，不在运行时解析任意表达式。
type expression struct {
	Var     []string        `json:"var"`
	Literal json.RawMessage `json:"literal"`
	Op      string          `json:"op"`
	Args    []expression    `json:"args"`
}

// UnmarshalJSON 防止显式空 op/args 被解码成零值而绕过正式能力白名单。
// 其余字段保留既有严格解码及大小写行为，不重新解释旧变量路径。
func (e *expression) UnmarshalJSON(raw []byte) error {
	type wire expression
	var decoded wire
	if err := decodeJSON(raw, &decoded); err != nil {
		return err
	}
	var keys map[string]json.RawMessage
	if err := decodeJSON(raw, &keys); err != nil {
		return err
	}
	for key := range keys {
		switch strings.ToLower(key) {
		case "op":
			if decoded.Op == "" {
				return ErrDefinition
			}
		case "args":
			if decoded.Args == nil {
				return ErrDefinition
			}
		}
	}
	*e = expression(decoded)
	return nil
}

type node struct {
	ID        string                `json:"id"`
	Type      string                `json:"type"`
	Version   string                `json:"node_version"`
	Inputs    map[string]expression `json:"inputs"`
	Outputs   map[string]expression `json:"outputs"`
	Resource  *ResourceRef          `json:"resource_ref"`
	TimeoutMS int                   `json:"timeout_ms"`
}

type edge struct {
	Source string `json:"source"`
	Target string `json:"target"`
	Port   string `json:"source_port"`
	Input  string `json:"target_port"`
}

type definition struct {
	Schema     string                     `json:"schema_version"`
	WorkflowID string                     `json:"workflow_id"`
	Input      map[string]field           `json:"inputs"`
	Output     map[string]field           `json:"outputs"`
	Nodes      []node                     `json:"nodes"`
	Edges      []edge                     `json:"edges"`
	Policy     map[string]json.RawMessage `json:"policy"`
}

// Plan 是从封存快照编译出的执行计划，不向调度器暴露图内部的可变索引。
type Plan struct {
	def       definition
	nodes     map[string]node
	in        map[string][]edge
	out       map[string][]edge
	order     []string
	deps      map[ResourceRef]Dependency
	startID   string
	candidate bool
}

// Compile 先核对封存用途和两个不可变摘要，再严格解析。派发授权不属于编译职责。
func Compile(v Version, b Binding, purpose string) (*Plan, error) {
	return compile(v, b, purpose, false)
}

// compile 的候选开关仅供领域包内测试使用，不从快照或宿主配置读取。
// 未完成注册与封存验收的 W3 语义不能经正式入口进入调度器。
func compile(v Version, b Binding, purpose string, candidate bool) (*Plan, error) {
	if (purpose != "DEBUG" && purpose != "RELEASE") || v.WorkflowID != b.WorkflowID || v.VersionID != b.VersionID ||
		(purpose == "DEBUG" && v.Purpose != "DEBUG") ||
		(purpose == "RELEASE" && v.Purpose != "RELEASE_CANDIDATE") {
		return nil, ErrSnapshot
	}
	if !matches(v.Definition, b.DefinitionDigest) || !matches(v.Manifest, b.ManifestDigest) {
		return nil, ErrSnapshot
	}
	p := &Plan{nodes: map[string]node{}, in: map[string][]edge{}, out: map[string][]edge{}, candidate: candidate}
	if decodeJSON(v.Definition, &p.def) != nil || p.def.WorkflowID != b.WorkflowID {
		return nil, ErrDefinition
	}
	if p.def.Schema != "1.0" || p.def.Policy == nil || len(p.def.Policy) != 0 ||
		!validSchema(p.def.Input) || !validSchema(p.def.Output) {
		return nil, ErrDefinition
	}
	if err := p.indexNodes(candidate); err != nil {
		return nil, err
	}
	if err := p.indexEdges(); err != nil {
		return nil, err
	}
	if err := p.sortAndCheck(); err != nil {
		return nil, err
	}
	if err := p.pinDependencies(v.Manifest); err != nil {
		return nil, err
	}
	return p, nil
}

// matches 不把非法 JSON 接受为可编译快照，也不在错误中输出正文。
func matches(raw json.RawMessage, want string) bool {
	got, err := CanonicalDigest(raw)
	return err == nil && got == want
}

// indexNodes 保证只有一个入口和一个出口，拒绝未注册能力与不适用配置。
func (p *Plan) indexNodes(candidate bool) error {
	if len(p.def.Nodes) < 2 || len(p.def.Nodes) > maxNodes {
		return ErrDefinition
	}
	endCount := 0
	for _, n := range p.def.Nodes {
		if !isRef(n.ID) || p.nodes[n.ID].ID != "" || n.Version != "1" || !validNode(n, candidate) {
			return ErrDefinition
		}
		p.nodes[n.ID] = n
		if n.Type == "start" {
			if p.startID != "" {
				return ErrDefinition
			}
			p.startID = n.ID
		}
		if n.Type == "end" {
			endCount++
		}
	}
	if p.startID == "" || endCount != 1 {
		return ErrDefinition
	}
	return nil
}

// validNode 按最小 DSL 能力校验，不把超时、端口或策略静默忽略。
func validNode(n node, candidate bool) bool {
	if n.Type != "mcp_tool" && (n.Resource != nil || n.TimeoutMS != 0) {
		return false
	}
	// 未批准的表达式也属于能力扩展；MCP 参数不借用本地候选开关。
	if !candidate || n.Type == "mcp_tool" {
		for _, exprs := range []map[string]expression{n.Inputs, n.Outputs} {
			for _, e := range exprs {
				if e.Op != "" || e.Args != nil {
					return false
				}
			}
		}
	}
	switch n.Type {
	case "start":
		return len(n.Inputs)+len(n.Outputs) == 0
	case "end", "assign":
		return len(n.Inputs) == 0
	case "if_else":
		_, ok := n.Inputs["condition"]
		return ok && len(n.Inputs) == 1 && len(n.Outputs) == 0
	case "mcp_tool":
		return n.Resource != nil && validResource(*n.Resource) && n.TimeoutMS >= 0 &&
			n.TimeoutMS <= 30000 && len(n.Outputs) == 0
	case "aggregate", "list_transform", "template":
		return candidate && validTransform(n)
	default:
		return false
	}
}

// validResource 拒绝 latest 等可变版本，资源三元组必须都是受控引用，防止封存后漂移。
func validResource(r ResourceRef) bool {
	return isRef(r.ResourceID) && isRef(r.Version) && !strings.EqualFold(r.Version, "latest") && isRef(r.Action)
}

// indexEdges 保证端口与节点类型匹配且没有重复边；禁止自环及从出口继续执行。
func (p *Plan) indexEdges() error {
	if len(p.def.Edges) > maxNodes*4 {
		return ErrDefinition
	}
	seen := map[edge]bool{}
	for _, e := range p.def.Edges {
		from, to := p.nodes[e.Source], p.nodes[e.Target]
		if from.ID == "" || to.ID == "" || from.Type == "end" || to.Type == "start" ||
			e.Source == e.Target || e.Input != "" || seen[e] {
			return ErrDefinition
		}
		if from.Type == "if_else" {
			if e.Port != "true" && e.Port != "false" {
				return ErrDefinition
			}
		} else if e.Port != "" {
			return ErrDefinition
		}
		seen[e] = true
		p.out[e.Source] = append(p.out[e.Source], e)
		p.in[e.Target] = append(p.in[e.Target], e)
	}
	return nil
}

// sortAndCheck 使用稳定拓扑顺序。唯一源和汇保证节点可从开始到达并可汇入结束。
func (p *Plan) sortAndCheck() error {
	degree := map[string]int{}
	for _, n := range p.def.Nodes {
		degree[n.ID] = len(p.in[n.ID])
		if n.Type != "start" && degree[n.ID] == 0 || n.Type != "end" && len(p.out[n.ID]) == 0 {
			return ErrDefinition
		}
		if n.Type == "if_else" && !hasBothBranches(p.out[n.ID]) {
			return ErrDefinition
		}
	}
	queue := []string{p.startID}
	for i := 0; i < len(queue); i++ {
		id := queue[i]
		p.order = append(p.order, id)
		for _, e := range p.out[id] {
			degree[e.Target]--
			if degree[e.Target] == 0 {
				queue = append(queue, e.Target)
			}
		}
	}
	if len(p.order) != len(p.nodes) {
		return ErrDefinition
	}
	return p.checkReferences()
}

// hasBothBranches 要求条件节点同时具备 true 与 false 出边，避免运行时出现无定义的落点。
func hasBothBranches(edges []edge) bool {
	var yes, no bool
	for _, e := range edges {
		yes = yes || e.Port == "true"
		no = no || e.Port == "false"
	}
	return yes && no
}

// pinDependencies 以封存的确切资源三元组解析 MCP，不接受清单外或未用清单项。
func (p *Plan) pinDependencies(raw json.RawMessage) error {
	var manifest []Dependency
	if decodeJSON(raw, &manifest) != nil || manifest == nil {
		return ErrDefinition
	}
	p.deps = make(map[ResourceRef]Dependency, len(manifest))
	for _, dep := range manifest {
		_, duplicate := p.deps[dep.ResourceRef]
		if !validResource(dep.ResourceRef) || !isDigest(dep.InterfaceDigest) || duplicate ||
			dep.ArtifactDigest != "" && !isDigest(dep.ArtifactDigest) {
			return ErrDefinition
		}
		p.deps[dep.ResourceRef] = dep
	}
	used := map[ResourceRef]bool{}
	for _, n := range p.def.Nodes {
		if n.Resource != nil {
			if _, exists := p.deps[*n.Resource]; !exists {
				return ErrDefinition
			}
			used[*n.Resource] = true
		}
	}
	if len(used) != len(p.deps) {
		return ErrDefinition
	}
	return nil
}
