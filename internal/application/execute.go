package application

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"kaiwu-ai/workflow-engine/internal/domain"
)

// Execute 由本地调度入口显式驱动；不会启动后台进程或自动重投非终态运行。
func (e *Engine) Execute(parent context.Context, id string) (Run, error) {
	ctx, d, err := e.claim(parent, id)
	if err != nil {
		return Run{}, err
	}
	output, err := e.execute(ctx, id, d)
	return e.finish(id, output, err)
}

// execute 按顺序读取权威快照、编译和校验输入，任一步异常都不触发外部节点。
func (e *Engine) execute(ctx context.Context, id string, d Dispatch) (json.RawMessage, error) {
	if ctx.Err() != nil || e.guard.AuthorizeDispatch(ctx, d) != nil {
		return nil, ErrPermission
	}
	v, err := e.source.LoadVersion(ctx, d)
	if err != nil {
		return nil, ErrSnapshot
	}
	p, err := domain.Compile(v, d.Binding, d.Purpose)
	if err != nil {
		return nil, err
	}
	raw, err := e.source.LoadInput(ctx, d)
	if err != nil {
		return nil, ErrSnapshot
	}
	input, err := p.CheckInput(raw)
	if err != nil {
		return nil, err
	}
	return e.walk(ctx, id, d, p, input)
}

// walk 用稳定拓扑序执行。只有到达节点的边会激活后继；跳过的路径不写变量。
func (e *Engine) walk(
	ctx context.Context, id string, d Dispatch, p *domain.Plan, input map[string]any,
) (json.RawMessage, error) {
	pool := map[string]map[string]any{p.StartID(): input}
	reached := map[string]string{}
	for index := 0; index < p.StepCount(); index++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := p.StepAt(index)
		if !p.IsActive(n.ID, reached) {
			e.nodeEvent(id, n.ID, "SKIPPED", "")
			continue
		}
		e.nodeEvent(id, n.ID, "NODE_RUNNING", "")
		values, port, err := e.evaluate(ctx, id, d, p, n, pool)
		var output json.RawMessage
		if err == nil && n.Type == "end" {
			// 发布输出前验证展开体积；无法交付的结束节点不报告成功。
			output, err = domain.EncodePayload(values)
		}
		if err != nil {
			state := "NODE_FAILED"
			if errors.Is(err, ErrUnknown) {
				state = "NODE_RECOVERY_REQUIRED"
			}
			e.nodeEvent(id, n.ID, state, "")
			return nil, err
		}
		e.nodeEvent(id, n.ID, "NODE_SUCCEEDED", "")
		reached[n.ID], pool[n.ID] = port, values
		if n.Type == "end" {
			return output, nil
		}
	}
	return nil, ErrDefinition
}

// evaluate 将验证版外部适配与本地节点求值分开。持久调度只复用后者。
func (e *Engine) evaluate(
	ctx context.Context, id string, d Dispatch, p *domain.Plan, n domain.Step, pool map[string]map[string]any,
) (map[string]any, string, error) {
	if n.Type != "mcp_tool" {
		return p.EvaluateLocal(n.ID, pool)
	}
	dependency, args, err := p.ResolveToolCall(n.ID, pool)
	if err != nil {
		return nil, "", err
	}
	v, err := e.invoke(ctx, id, d, n, dependency, args)
	return v, "", err
}

// invoke 先写入调用意图，再在线验权。没有明确未发送凭据的错误一律待核对。
func (e *Engine) invoke(
	ctx context.Context, id string, d Dispatch, n domain.Step, dep Dependency, args map[string]any,
) (map[string]any, error) {
	if e.mcp == nil {
		return nil, ErrPermission
	}
	body, err := domain.EncodePayload(args)
	if err != nil {
		return nil, ErrInput
	}
	digest, err := domain.CanonicalDigest(body)
	if err != nil {
		return nil, ErrInput
	}
	invocation, err := NewID()
	if err != nil {
		return nil, err
	}
	call := Call{Dispatch: d, RunID: id, NodeID: n.ID, InvocationID: invocation,
		ExecutionEpoch: 1, Dependency: dep, InputDigest: digest}
	e.nodeEvent(id, n.ID, "CALL_INTENT", invocation)
	if ctx.Err() != nil || e.guard.AuthorizeCall(ctx, call) != nil {
		return nil, ErrPermission
	}
	timeout := 10 * time.Second
	if n.TimeoutMS > 0 {
		timeout = time.Duration(n.TimeoutMS) * time.Millisecond
	}
	callCtx, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	if callCtx.Err() != nil || !e.allowSend(id, n.ID, invocation) {
		return nil, ErrNotSent
	}
	// 只在真实受管适配器中提供参数，授权服务不必读取业务正文。
	call.Input = body
	return callMCP(callCtx, e.mcp, call)
}

// allowSend 将派发闸门和取消置于同一锁边界；成功即按在途处理。
func (e *Engine) allowSend(id, nodeID, invocation string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := e.runs[id]
	if r.view.State != Running {
		return false
	}
	e.appendEvent(r, Event{State: "CALL_DISPATCHED", NodeID: nodeID, InvocationID: invocation})
	return true
}

// callMCP 不复用预设重试器。不知请求是否到达时，取消也不能覆盖待核对状态。
func callMCP(ctx context.Context, adapter MCP, call Call) (map[string]any, error) {
	raw, err := adapter.Invoke(ctx, call)
	if errors.Is(err, ErrNotSent) {
		return nil, ErrNotSent
	}
	if err != nil {
		return nil, ErrUnknown
	}
	var result any
	if _, err := domain.CanonicalDigest(raw); err != nil || domain.DecodeJSON(raw, &result) != nil {
		return nil, ErrInput
	}
	return map[string]any{"result": result}, nil
}

func (e *Engine) nodeEvent(id, nodeID, state, invocation string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.appendEvent(e.runs[id], Event{State: state, NodeID: nodeID, InvocationID: invocation})
}
