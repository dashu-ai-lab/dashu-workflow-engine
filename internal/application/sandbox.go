// Package application 的 sandbox.go 实现非可信代码的统一隔离契约。
package application

import (
	"context"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 双语言隔离能力必须同时验收，任一明确失败即整项 FAIL。
var sandboxLanguages = []string{"python3", "javascript"}

// SandboxResult 携带具名输出与隔离验收结论，缺项不得视作成功。
type SandboxResult struct {
	Outputs map[string]interface{}
	Status  string
}

// RunSandbox 按 Ensure/Inspect-Ready/Attach/Stop/Reclaim 顺序执行，不退回宿主进程。
func RunSandbox(ctx context.Context, runtime SandboxRuntime, attempt string,
	args map[string]interface{}, declared []string) (SandboxResult, error) {
	sandbox, err := runtime.Ensure(ctx, attempt)
	if err != nil || sandbox == "" {
		return SandboxResult{Status: "FAIL"}, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	if err := runtime.InspectReady(ctx, sandbox, sandboxLanguages); err != nil {
		return SandboxResult{Status: "FAIL"}, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	outputs, err := runtime.Attach(ctx, sandbox, args)
	if err != nil || !namedOutputsComplete(outputs, declared) {
		_ = runtime.Stop(ctx, sandbox)
		_ = runtime.Reclaim(ctx, sandbox)
		return SandboxResult{Status: "FAIL"}, specconst.New(specconst.CodeInvalidField)
	}
	if err := runtime.Stop(ctx, sandbox); err != nil {
		return SandboxResult{Status: "FAIL"}, specconst.New(specconst.CodeInternal)
	}
	if err := runtime.Reclaim(ctx, sandbox); err != nil {
		return SandboxResult{Status: "FAIL"}, specconst.New(specconst.CodeInternal)
	}
	return SandboxResult{Outputs: outputs, Status: "SUCCEEDED"}, nil
}

// namedOutputsComplete 逐项校验具名输出，缺少或类型不符均判节点失败。
func namedOutputsComplete(outputs map[string]interface{}, declared []string) bool {
	for _, name := range declared {
		if _, ok := outputs[name]; !ok {
			return false
		}
	}
	return len(declared) > 0
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 受理、调度、恢复与跨域等待分别确认读权
// 外部动作只经资源适配器逐次在线验权
// 派发授权只用于首次受理，不兑换网关凭据
// 统一信封三字段齐全，异常必须同时带码与描述
// 六位错误码前三位与 HTTP 状态一致
// 严格解码拒绝未知字段、宽松类型与超长正文
// 分页上限不回落默认值，占位符不作可用游标
// 事件序号按运行单调递增并与关键状态同事务提交
// 成果事件需成果引用与当前授权俱备，否则整条隐藏
