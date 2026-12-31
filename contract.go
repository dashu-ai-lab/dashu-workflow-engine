// Package workflowengine 装配大树工作流服务，并兼容现有模块调用入口。
package workflowengine

import "dashu-ai/workflow-engine/internal/application"

// 保留原类型身份和方法集；既有进程入口与适配器不用随内部拆包迁移。
type (
	Binding     = application.Binding
	Dispatch    = application.Dispatch
	Source      = application.Source
	Version     = application.Version
	Guard       = application.Guard
	MCP         = application.MCP
	Call        = application.Call
	ResourceRef = application.ResourceRef
	Dependency  = application.Dependency
	State       = application.State
	Run         = application.Run
	Event       = application.Event
	Engine      = application.Engine
)

// 状态沿用原持久化与 HTTP 取值，本次迁移不修改对外状态机。
const (
	Queued           = application.Queued
	Running          = application.Running
	Waiting          = application.Waiting
	Cancelling       = application.Cancelling
	Cancelled        = application.Cancelled
	Succeeded        = application.Succeeded
	Failed           = application.Failed
	RecoveryRequired = application.RecoveryRequired
)

// 众多适配器用 errors.Is 做决策；这里复用同一哨兵，不重新创建错误。
var (
	ErrDefinition           = application.ErrDefinition
	ErrSnapshot             = application.ErrSnapshot
	ErrInput                = application.ErrInput
	ErrPermission           = application.ErrPermission
	ErrConflict             = application.ErrConflict
	ErrIdempotency          = application.ErrIdempotency
	ErrNotFound             = application.ErrNotFound
	ErrCapacity             = application.ErrCapacity
	ErrNotSent              = application.ErrNotSent
	ErrUnknown              = application.ErrUnknown
	ErrPaused               = application.ErrPaused
	ErrAuthorityUnavailable = application.ErrAuthorityUnavailable
)

// New 构造进程内验证器；不隐式连接生产运行仓或启动后台调度。
func New(source Source, guard Guard, mcp MCP) (*Engine, error) {
	return application.New(source, guard, mcp)
}

func newID() (string, error) { return application.NewID() }
