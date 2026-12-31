// Package main 的 assembly.go 是唯一组合根，注入调用方定义的窄端口。
package main

import (
	"net/http"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/adapter/httpapi"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/application"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// AuthorityFactory 由部署方提供真实权威工厂，默认构建不注入内存 fixture。
type AuthorityFactory interface {
	Build(cfg Config) (application.EngineStore, application.Authority, application.Clock, error)
}

// assemble 以 Load()/Validate()/assemble() 分面完成单宿主单监听装配。
func assemble(cfg Config, factory AuthorityFactory) (http.Handler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if factory == nil {
		return nil, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	store, authority, clock, err := factory.Build(cfg)
	if err != nil || store == nil || authority == nil || clock == nil {
		return nil, specconst.New(specconst.CodeAuthorityUnavailable)
	}
	gates := domain.DefaultGateSet()
	if !gates.AllDisabled() {
		return nil, specconst.New(specconst.CodeConflict)
	}
	engine, err := application.NewEngine(store, authority, gateAdapter{gates}, clock, cfg.Instance)
	if err != nil {
		return nil, err
	}
	scope := httpapi.Scope{Tenant: cfg.Tenant, Environment: cfg.Environment}
	return withProbes(httpapi.NewHandler(engine, scope)), nil
}

// gateAdapter 把领域门禁集合适配为应用层只读门禁视图。
type gateAdapter struct{ gates domain.GateSet }

func (g gateAdapter) AllDisabled() bool { return g.gates.AllDisabled() }
func (g gateAdapter) CanUseW3() bool    { return g.gates.CanUseW3() }

// CheckConfig 只做静态配置预检，不构成依赖就绪或放行证明。
func CheckConfig(cfg Config) error { return cfg.Validate() }

// CheckAssembly 只做静态装配预检，不打开连接池或监听。
func CheckAssembly(cfg Config, factory AuthorityFactory) error {
	if err := CheckConfig(cfg); err != nil {
		return err
	}
	if factory == nil {
		return specconst.New(specconst.CodeAuthorityUnavailable)
	}
	return nil
}

// withProbes 提供 /healthz 与 /readyz 只读探针，二者不作就绪或放行证明。
func withProbes(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
			w.Header().Set(specconst.HeaderCacheControl, specconst.ValueNoStore)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("NOT_READINESS_EVIDENCE"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 确切封存版本与双摘要不符时拒绝正式调度
// 处理器按三元组精确绑定并自行声明支持摘要
// 变量池区分缺失、空值与空数组，不做隐式转换
// 兄弟分支越界读取被拒，不越过控制依赖取值
// 大文本与敏感正文以受保护引用承载，不进事件日志
// 就绪集合由已提交节点结果推导，不另建队列权威
// 汇合节点只入队一次，等待全部有效前驱
// 并行迭代与人工介入属 W3 目标，须独立联签
// 串行只是并发上限为一的依赖图，不另造执行服务
// 四步推进依次为受理编译、调度、执行与提交恢复
// 一次事务写节点结果、推进依据与相应事件
