package application

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"dashu-ai/workflow-engine/internal/domain"
)

const maxLocalRuns = 256

type scopeKey struct{ tenant, environment, key string }
type attemptKey struct{ tenant, environment, task, attempt string }

type record struct {
	// accepted 是启动时的原始回执，重放不会把新状态或成果当成受理结果返回。
	accepted Run
	view     Run
	dispatch Dispatch
	events   []Event
	stop     context.CancelFunc
}

// Engine 是仅供本地验证的进程内运行仓。不能代替生产数据库及 HTTP 鉴权。
// 外部接口调用期间不持锁；同一运行同时只允许一个执行者进入调度。
type Engine struct {
	mu       sync.Mutex
	source   Source
	guard    Guard
	mcp      MCP
	now      func() time.Time
	runs     map[string]*record
	keys     map[scopeKey]string
	attempts map[attemptKey]string
}

// New 只从显式依赖获取定义和授权；不提供放行所有请求的默认实现。
func New(source Source, guard Guard, mcp MCP) (*Engine, error) {
	if source == nil || guard == nil {
		return nil, ErrPermission
	}
	return &Engine{
		source: source, guard: guard, mcp: mcp, now: time.Now,
		runs: map[string]*record{}, keys: map[scopeKey]string{}, attempts: map[attemptKey]string{},
	}, nil
}

// Start 原子登记启动事实，不在接纳时运行节点；重复尝试只返回原运行。
func (e *Engine) Start(ctx context.Context, key string, d Dispatch) (Run, error) {
	d.Deadline = d.Deadline.UTC()
	if !ValidDispatch(key, d) {
		return Run{}, ErrInput
	}
	if err := e.guard.AuthorizeDispatch(ctx, d); err != nil {
		return Run{}, ErrPermission
	}
	if err := ctx.Err(); err != nil {
		return Run{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	k := scopeKey{d.TenantID, d.EnvironmentRef, key}
	a := attemptKey{d.TenantID, d.EnvironmentRef, d.TaskID, d.AttemptID}
	if id := e.keys[k]; id != "" {
		return e.replay(id, d)
	}
	if id := e.attempts[a]; id != "" {
		// 也登记新键，使该键不能被拿去创建不同尝试。
		view, err := e.replay(id, d)
		if err == nil {
			if len(e.keys) >= maxLocalRuns*8 {
				return Run{}, ErrCapacity
			}
			e.keys[k] = id
		}
		return view, err
	}
	if !d.Deadline.After(e.now()) {
		return Run{}, ErrPermission
	}
	if len(e.runs) >= maxLocalRuns || len(e.keys) >= maxLocalRuns*8 {
		return Run{}, ErrCapacity
	}
	id, err := NewID()
	if err != nil {
		return Run{}, err
	}
	r := &record{view: Run{ID: id, Epoch: 1}, dispatch: d}
	e.appendState(r, Queued)
	r.accepted = r.snapshot()
	e.keys[k], e.attempts[a], e.runs[id] = id, id, r
	return r.accepted, nil
}

// ValidDispatch 只校验启动命令的结构；调用者仍须单独向权威服务验权。
func ValidDispatch(key string, d Dispatch) bool {
	if d.Purpose != "DEBUG" && d.Purpose != "RELEASE" || d.Purpose == "DEBUG" && d.ReleaseRef != "" ||
		d.Purpose == "RELEASE" && !domain.IsRef(d.ReleaseRef) || d.Deadline.IsZero() {
		return false
	}
	for _, ref := range []string{key, d.TenantID, d.EnvironmentRef, d.TaskID, d.AttemptID,
		d.GrantRef, d.InputRef, d.Binding.WorkflowID, d.Binding.VersionID} {
		if !domain.IsRef(ref) {
			return false
		}
	}
	return domain.IsDigest(d.Binding.DefinitionDigest) && domain.IsDigest(d.Binding.ManifestDigest)
}

// replay 只在派发参数逐项相同时返回原受理结果；异参不能借同键取得不同运行。
func (e *Engine) replay(id string, d Dispatch) (Run, error) {
	r := e.runs[id]
	if r.dispatch != d {
		return Run{}, ErrConflict
	}
	return r.accepted, nil
}

// Inspect 仅限服务的受信适配层使用；调用方负责先进行租户与任务授权。
func (e *Engine) Inspect(id string) (Run, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if r := e.runs[id]; r != nil {
		return r.snapshot(), nil
	}
	return Run{}, ErrNotFound
}

// Events 按排他序号读取有界页面；内存版本不支持跨重启游标。
func (e *Engine) Events(id string, after uint64, limit int) ([]Event, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := e.runs[id]
	if r == nil {
		return nil, ErrNotFound
	}
	if limit < 1 || limit > 100 || after > r.view.EventSeq {
		return nil, ErrInput
	}
	end := min(int(after)+limit, len(r.events))
	return append([]Event{}, r.events[int(after):end]...), nil
}

// Cancel 对未派发运行可立即生效；在途调用只能请求取消，不能伪造终态。
func (e *Engine) Cancel(id string, epoch uint64) (Run, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := e.runs[id]
	if r == nil {
		return Run{}, ErrNotFound
	}
	if epoch != r.view.Epoch {
		return Run{}, ErrConflict
	}
	switch r.view.State {
	case Queued:
		e.appendState(r, Cancelled)
	case Running:
		e.appendState(r, Cancelling)
		r.stop()
	case Cancelling, Cancelled:
	default:
		return Run{}, ErrConflict
	}
	return r.snapshot(), nil
}

// claim 在锁内接管唯一的本地执行权；对终态或重复执行请求明确拒绝。
func (e *Engine) claim(parent context.Context, id string) (context.Context, Dispatch, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := e.runs[id]
	if r == nil {
		return nil, Dispatch{}, ErrNotFound
	}
	if r.view.State != Queued {
		return nil, Dispatch{}, ErrConflict
	}
	ctx, cancel := context.WithDeadline(parent, r.dispatch.Deadline)
	r.stop = cancel
	e.appendState(r, Running)
	return ctx, r.dispatch, nil
}

// finish 保留未知副作用的优先级，不让取消或超时覆盖未知结果。
func (e *Engine) finish(id string, output json.RawMessage, err error) (Run, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := e.runs[id]
	r.stop()
	r.stop = nil
	switch {
	case errors.Is(err, ErrUnknown):
		e.appendState(r, RecoveryRequired)
	case r.view.State == Cancelling:
		e.appendState(r, Cancelled)
	case err != nil:
		e.appendState(r, Failed)
	default:
		r.view.Output = bytes.Clone(output)
		e.appendState(r, Succeeded)
	}
	return r.snapshot(), err
}

// appendState 把状态推进与事件写入绑定为一次调用，禁止只改状态而不留事件。
func (e *Engine) appendState(r *record, state State) {
	r.view.State = state
	e.appendEvent(r, Event{State: string(state)})
}

// appendEvent 在锁内分配单调递增序号和时间，事件页按该序号游标读取。
func (e *Engine) appendEvent(r *record, event Event) {
	r.view.EventSeq++
	event.Seq, event.At = r.view.EventSeq, e.now().UTC()
	r.events = append(r.events, event)
}

// snapshot 深拷贝输出正文，调用方不能借返回值改写运行内部状态。
func (r *record) snapshot() Run {
	v := r.view
	v.Output = bytes.Clone(v.Output)
	return v
}

// NewID 生成随机运行标识，不包含任务、员工或输入信息。
func NewID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}
