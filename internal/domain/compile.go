// Package domain 的 compile.go 负责封存图编译与内部计划派生。
package domain

import (
	"errors"
	"regexp"
	"strings"
)

// 编译期红线：凭据、后端管理凭据与运行时主机地址不得写进 DSL。
var credentialPattern = regexp.MustCompile(`(?i)(secret|token|password|credential|host_addr|admin_key)`)

// 摘要必须是 sha256: 加 64 位小写十六进制，不允许省略或宽松解析。
var digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// 首期本地切片可调度类型；未准入或未知类型一律显式拒绝，不以目录缓存冒充。
var schedulableNodeTypes = map[string]bool{
	"start": true, "end": true, "assign": true, "if_else": true,
}

const (
	registryRevisionV1 = "workflow-local-v1"
	maxGraphNodes      = 512
	contractDigestV1   = "sha256:" + "1111111111111111111111111111111111111111111111111111111111111111"
)

// ContractDigestV1 是首期本地切片处理器声明支持的唯一契约摘要。
func ContractDigestV1() string { return contractDigestV1 }

// RegistryRevisionV1 是能力目录修订，请求携带不同修订须拒绝。
func RegistryRevisionV1() string { return registryRevisionV1 }

// ValidateDigest 严格校验摘要形态，不允许以最新版补缺。
func ValidateDigest(digest string) error {
	if !digestPattern.MatchString(digest) {
		return errors.New("摘要必须为 sha256: 加 64 位小写十六进制")
	}
	return nil
}

// Compile 按确切封存版本、用途与双摘要编译；计划可从原封存内容重建。
func Compile(seal Seal, gates GateSet) (Plan, error) {
	plan := Plan{Seal: seal, Nodes: map[string]NodeSpec{},
		Predecessors: map[string][]string{}, IterationIndexes: map[string][]int{}}
	if err := validateSeal(seal); err != nil {
		return plan, err
	}
	if len(seal.Nodes) == 0 || len(seal.Nodes) > maxGraphNodes {
		return plan, errors.New("封存图节点数量越界")
	}
	for _, node := range seal.Nodes {
		if err := validateNode(node, gates); err != nil {
			return plan, err
		}
		plan.Nodes[node.ID] = node
	}
	for _, node := range seal.Nodes {
		for _, next := range node.Successors {
			if _, ok := plan.Nodes[next]; !ok {
				return plan, errors.New("后继节点不在封存图中")
			}
			plan.Predecessors[next] = append(plan.Predecessors[next], node.ID)
		}
	}
	if err := detectCycle(plan); err != nil {
		return plan, err
	}
	if err := checkJoinGate(plan, gates); err != nil {
		return plan, err
	}
	return plan, nil
}

// validateSeal 拒绝草稿、用途错配与摘要不符，不回退其他版本。
func validateSeal(seal Seal) error {
	if seal.VersionID == "" || seal.WorkflowID == "" || seal.SchemaVersion == "" {
		return errors.New("缺少确切封存版本或 schema_version")
	}
	if seal.Purpose != PurposeDebug && seal.Purpose != PurposeRelease {
		return errors.New("封存版本用途不合法")
	}
	if err := ValidateDigest(seal.DefinitionDigest); err != nil {
		return err
	}
	return ValidateDigest(seal.ManifestDigest)
}

// validateNode 校验三元组、处理器声明与 DSL 中的凭据红线。
func validateNode(node NodeSpec, gates GateSet) error {
	if node.ID == "" || node.Type == "" || node.NodeVersion == "" {
		return errors.New("节点声明缺少 id/type/node_version")
	}
	if node.ContractDigest != ContractDigestV1() {
		return errors.New("节点 contract_digest 与处理器声明不符")
	}
	if node.Type == "join" || node.Type == "subworkflow" {
		return errors.New("禁止独立 join 或 subworkflow 节点")
	}
	for name, expr := range node.Inputs {
		if credentialPattern.MatchString(name) || expressionCarriesCredential(expr) {
			return errors.New("DSL 或变量表达式携带凭据")
		}
	}
	if !gates.CanUseW3() && node.Type == "iteration" {
		return errors.New("并行迭代属 W3 目标，未获独立联签")
	}
	if !schedulableNodeTypes[node.Type] {
		return errors.New("未准入或未知节点类型不得编译：" + node.Type)
	}
	return nil
}

// expressionCarriesCredential 递归检查表达式键名，避免拼装后携带凭据。
func expressionCarriesCredential(expr Expression) bool {
	for key, child := range expr.Object {
		if credentialPattern.MatchString(key) || expressionCarriesCredential(child) {
			return true
		}
	}
	for _, part := range expr.Var {
		if credentialPattern.MatchString(part) {
			return true
		}
	}
	if text, ok := expr.Literal.(string); ok {
		return credentialPattern.MatchString(text)
	}
	return false
}

// detectCycle 检查工作流作为工具的递归环，不静默裁剪图。
func detectCycle(plan Plan) error {
	state := map[string]int{}
	var visit func(string) error
	visit = func(id string) error {
		if state[id] == 1 {
			return errors.New("封存图存在递归环")
		}
		if state[id] == 2 {
			return nil
		}
		state[id] = 1
		for _, next := range plan.Nodes[id].Successors {
			if err := visit(next); err != nil {
				return err
			}
		}
		state[id] = 2
		return nil
	}
	for id := range plan.Nodes {
		if err := visit(id); err != nil {
			return err
		}
	}
	return nil
}

// checkJoinGate 未通过 W3 验收的多入边汇合图必须明确拒绝而非串行冒充。
func checkJoinGate(plan Plan, gates GateSet) error {
	if gates.CanUseW3() {
		return nil
	}
	for id, predecessors := range plan.Predecessors {
		if len(predecessors) > 1 {
			return errors.New("多入边汇合图未获 W3 独立联签：" + strings.TrimSpace(id))
		}
	}
	return nil
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 大文本与敏感正文以受保护引用承载，不进事件日志
// 就绪集合由已提交节点结果推导，不另建队列权威
// 汇合节点只入队一次，等待全部有效前驱
// 并行迭代与人工介入属 W3 目标，须独立联签
// 串行只是并发上限为一的依赖图，不另造执行服务
// 四步推进依次为受理编译、调度、执行与提交恢复
// 一次事务写节点结果、推进依据与相应事件
// 提交时锁后复核租约所有者、纪元与取消条件
// 事务外运行节点与续租，不持行锁等待外部应答
// 交接按已提交、证实未发送、可信回执与未知分类
// 取消、撤权、接管与发送资格授予串行裁决
// 引擎终态不等于根任务终态，回传按原关联重送
// 运行库与对象仓独立账号、独立连接与本地事务
// 跨库外键、跨库连接查询与共享写角色一律拒绝
// 唯一 SQL 入口仅只读对齐，不参与通配执行
// 运行身份不执行建表或历史编号迁移脚本
// 两库按稳定标识对齐，域外引用由权威接口校验
// 写后确认从主库读取，不从滞后副本领取
// 固定加锁顺序为尝试、决定、运行，不引入分布式提交
// 恢复决定在租户与环境内一次消费，不改写输入版本
// 非可信代码经统一沙箱契约，不退回宿主进程
// 双语言隔离能力同时验收，任一失败即整项失败
// 具名输出逐项校验，缺项不得解锁后继
// 探针与静态预检不作依赖就绪或放行证明
// 默认构建不注入内存夹具或静态开发身份
// 证据按四级标注，静态校验不提级为联签或验收
// 门禁移交不等于解除，更不等于候选启用
// 归档不勾选未测试 Case，不解除待签台账
// 分层保持单向依赖，组内交接走应用端口
// 传输层不直接导入基础设施仓储实现
// 域外权威不可用时按对应依赖错误分级关闭
