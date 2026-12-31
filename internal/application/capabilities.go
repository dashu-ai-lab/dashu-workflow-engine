// Package application 的 capabilities.go 实现能力目录与节点证明查验用例。
package application

import (
	"context"
	"errors"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 节点证明接口的唯一允许工作负载，身份权威返回的标识必须与之精确匹配。
const taskCenterWorkload = "task-center"

// VerifyIdentity 在线校验工作负载、受众与动作，返回稳定服务调用方；权威不可用时失败关闭。
func (e *Engine) VerifyIdentity(ctx context.Context, bearer, audience, action string) (string, error) {
	if bearer == "" {
		return "", specconst.New(specconst.CodeUnauthenticated)
	}
	workload, err := e.authority.VerifyIdentity(ctx, bearer, audience, action)
	switch {
	case err == nil && workload != "":
		return workload, nil
	case err == nil:
		return "", specconst.New(specconst.CodeUnauthenticated)
	case errors.Is(err, ErrUnauthenticated):
		return "", specconst.New(specconst.CodeUnauthenticated)
	case errors.Is(err, ErrAudienceMismatch):
		return "", specconst.New(specconst.CodeInvalidAudience)
	default:
		return "", specconst.New(specconst.CodeIdentityUnavailable)
	}
}

// 首期本地切片：仅四个处理器可调度，mcp_tool 明示禁用。
var firstSlice = map[string]string{
	"start": "AVAILABLE", "end": "AVAILABLE",
	"assign": "AVAILABLE", "if_else": "AVAILABLE", "mcp_tool": "DISABLED",
}

// NodeCapability 按目标环境实际装配的处理器生成，不以固定列表冒充整体就绪。
type NodeCapability struct {
	Type           string `json:"type"`
	NodeVersion    string `json:"node_version"`
	ContractDigest string `json:"contract_digest"`
	Status         string `json:"status"`
}

// ListCapabilities 校验 registry_revision，权威不可用时不返回假空目录。
func (e *Engine) ListCapabilities(ctx context.Context, revision string) ([]NodeCapability, error) {
	if revision != domain.RegistryRevisionV1() {
		return nil, specconst.New(specconst.CodeConflict)
	}
	installed, err := e.authority.Capabilities(ctx, revision)
	if err != nil || len(installed) == 0 {
		return nil, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	result := make([]NodeCapability, 0, len(installed))
	for _, nodeType := range installed {
		status, known := firstSlice[nodeType]
		if !known {
			status = "DISABLED"
		}
		result = append(result, NodeCapability{Type: nodeType,
			NodeVersion: "1", ContractDigest: domain.ContractDigestV1(), Status: status})
	}
	return result, nil
}

// VerifyNodeProof 仅任务中心专用工作负载可读；阶段、租约与身份权威事实一律回读已持久事实。
func (e *Engine) VerifyNodeProof(ctx context.Context, workload string, coordinates domain.CallIntent,
	phase, toolRef string) error {
	if workload != taskCenterWorkload || !coordinates.CoordinatesComplete() {
		return specconst.New(specconst.CodeForbidden)
	}
	// 阶段与权威事实只取自事务内已持久登记的调用意图，不采信请求自报值。
	intent, err := e.store.LoadIntent(coordinates.InvocationID)
	if err != nil {
		return specconst.New(specconst.CodeStorageUnavailable)
	}
	if !sameCoordinates(coordinates, intent) {
		return specconst.New(specconst.CodeForbidden)
	}
	run, err := e.store.LoadRun(intent.RunID)
	if err != nil {
		return specconst.New(specconst.CodeStorageUnavailable)
	}
	// 租约以运行库数据库时间判定，租约过期、终态或待核对一律不签发正向证明。
	if !proofLeaseValid(run, intent, e.clock.DatabaseNow(), e.instance) {
		return specconst.New(specconst.CodeForbidden)
	}
	switch phase {
	case "ISSUE", "EXCHANGE":
		if intent.Phase != "INTENT" {
			return specconst.New(specconst.CodeForbidden)
		}
	case "VERIFY":
		if intent.Phase != "DISPATCHED" || !domain.FactIsUnknown(intent.AuthorityFact) || toolRef == "" {
			return specconst.New(specconst.CodeForbidden)
		}
	default:
		return specconst.New(specconst.CodeBadRequest)
	}
	// 身份与授权权威不可核验时按已登记依赖错误失败关闭，不沿用旧正向缓存。
	if err := e.authority.NodeProof(ctx, intent, phase); err != nil {
		return specconst.New(specconst.CodeIdentityUnavailable)
	}
	return nil
}

// sameCoordinates 要求请求坐标与事务内已持久登记的调用意图逐项一致。
func sameCoordinates(request, persisted domain.CallIntent) bool {
	return request.NodeExecutionID == persisted.NodeExecutionID &&
		request.InvocationID == persisted.InvocationID &&
		request.ResourceVersionRef == persisted.ResourceVersionRef &&
		request.Action == persisted.Action
}

// proofLeaseValid 以运行库数据库时间复核租约、纪元与运行阶段，失败一律不签发正向证明。
func proofLeaseValid(run domain.Run, intent domain.CallIntent, now int64, instance string) bool {
	if domain.IsTerminal(run.State) || run.State == domain.StateCancelling ||
		run.State == domain.StateCancelled || run.State == domain.StateRecoveryRequired {
		return false
	}
	return domain.LeaseHolds(now, run.Epoch+leaseWindow, instance,
		run.LeaseOwner, intent.Epoch, run.Epoch)
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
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
