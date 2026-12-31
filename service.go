package workflowengine

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"dashu-ai/workflow-engine/internal/adapter/httpapi"
)

// ServiceDatabase 必须连接引擎主库。调用方负责最小权限连接池和迁移，不由 HTTP 服务自动建表。
type ServiceDatabase interface {
	SchedulerDatabase
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// ServiceOptions 为单个后台队列分配作用域。HTTP 访问范围独立由每次已验证的工作负载决定。
// CursorKey 由部署方通过安全配置提供，副本间一致；轮换后旧游标需重新建立基线。
type ServiceOptions struct {
	QueueScope QueueScope
	WorkerRef  string
	LeaseTTL   time.Duration
	QueuePoll  time.Duration
	CursorKey  []byte
}

// ServiceDependencies 不提供放行或模拟外部调用的默认项。所有事实都由其权威端口提供。
// QueueError 只接收固定分类，不包含对象正文、访问令牌或数据库原始错误。
type ServiceDependencies struct {
	DB          ServiceDatabase
	HTTPAuth    HTTPAuthority
	Dispatch    DispatchAuthority
	Cancel      CancelGuard
	Resume      ResumeGuard
	Source      Source
	Results     ResultWriter
	Checkpoints CheckpointObjects
	Pause       LocalPausePolicy
	QueueError  func(error)
	// Ready 检查受管依赖是否可用，不替代每个命令的在线授权；本地组件可省略。
	Ready func(context.Context) error
}

// Service 组合 HTTP、持久仓与后台队列。它既不持有全局依赖，也不启动未获准的外部节点。
type Service struct {
	http    httpBinding
	queue   *PersistentQueue
	report  func(error)
	serving atomic.Bool
}

// NewService 是生产宿主的装配入口；真实治理、定义和存储适配器未配置时拒绝实例化。
func NewService(opt ServiceOptions, d ServiceDependencies) (*Service, error) {
	if d.DB == nil || d.HTTPAuth == nil || d.QueueError == nil || len(opt.CursorKey) < 32 {
		return nil, ErrInput
	}
	// 专用对象实例必须与后台队列的授权范围一致；错配配置不能启动后才发现无法恢复。
	if objects, ok := d.Checkpoints.(*PostgresCheckpointObjects); ok &&
		!objects.MatchesScope(opt.QueueScope.TenantID, opt.QueueScope.EnvironmentRef) {
		return nil, ErrInput
	}
	cp, err := NewPersistentCheckpoints(d.DB, d.Checkpoints)
	if err != nil {
		return nil, err
	}
	scheduler, err := NewCheckpointScheduler(cp, d.Source, d.Results, d.Pause)
	if err != nil {
		return nil, err
	}
	queue, err := NewPersistentQueue(scheduler, opt.QueueScope, opt.WorkerRef, opt.LeaseTTL, opt.QueuePoll)
	if err != nil {
		return nil, err
	}
	api, err := bindHTTP(d, cp, opt.CursorKey)
	if err != nil {
		return nil, err
	}
	return &Service{http: api, queue: queue, report: d.QueueError}, nil
}

// Handler 返回内部 API，供已具备安全传输和生命周期的上层宿主挂载。
func (s *Service) Handler() http.Handler { return s.http.handler }

// Serve 在确认已迁移的主库后启动 HTTP 和后台队列，共享退出生命周期。
// 非回环 TCP 必须配置 TLS 1.3 双向认证；传输验证不能替代 HTTPAuthority 的工作负载和对象验权。
func (s *Service) Serve(ctx context.Context, listener net.Listener, security *tls.Config) error {
	if listener == nil || !s.serving.CompareAndSwap(false, true) {
		return ErrInput
	}
	defer s.serving.Store(false)
	secure, err := serviceListener(listener, security)
	if err != nil {
		return err
	}
	defer secure.Close()
	if err := s.CheckReady(ctx); err != nil {
		return err
	}
	return s.serveReady(ctx, secure)
}

// CheckReady 复用正式启动的存储和权威探针，不监听、不启动队列，也不替代业务验权。
// 两类依赖共享一次超时预算；存储失败时不请求权威，只返回固定错误分类。
func (s *Service) CheckReady(ctx context.Context) error {
	probe, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if s.http.storageReady(probe) != nil || probe.Err() != nil {
		return ErrStoreUnavailable
	}
	if s.http.authorityReady != nil && (s.http.authorityReady(probe) != nil || probe.Err() != nil) {
		return ErrAuthorityUnavailable
	}
	return nil
}

// serviceListener 只接受 TCP；仅在回环保留明文和单向 TLS 兼容。
func serviceListener(listener net.Listener, security *tls.Config) (net.Listener, error) {
	addr, ok := listener.Addr().(*net.TCPAddr)
	if !ok || addr == nil {
		return nil, ErrPermission
	}
	loopback := addr.IP.IsLoopback()
	if security == nil {
		if !loopback {
			return nil, ErrPermission
		}
		return listener, nil
	}
	cfg := security.Clone()
	if !loopback {
		// 禁止在握手时替换已校验配置；客户端信任池必须显式装有证书。
		if cfg.GetConfigForClient != nil || cfg.MinVersion < tls.VersionTLS13 ||
			(cfg.MaxVersion != 0 && cfg.MaxVersion < cfg.MinVersion) ||
			cfg.ClientAuth != tls.RequireAndVerifyClientCert || cfg.ClientCAs == nil ||
			len(cfg.ClientCAs.Subjects()) == 0 {
			return nil, ErrPermission
		}
		cfg.ClientCAs = cfg.ClientCAs.Clone()
	} else if cfg.MinVersion < tls.VersionTLS12 {
		cfg.MinVersion = tls.VersionTLS12
	}
	if len(cfg.Certificates) == 0 && cfg.GetCertificate == nil && cfg.GetConfigForClient == nil {
		return nil, ErrInput
	}
	return tls.NewListener(listener, cfg), nil
}

// serveReady 让 HTTP 与后台队列共享退出生命周期：任一路径先结束都取消另一路，
// 再在独立有界上下文内优雅停机。停机取消不是业务取消，不会写运行终态。
func (s *Service) serveReady(ctx context.Context, listener net.Listener) error {
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	server := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	httpDone, queueDone := make(chan error, 1), make(chan error, 1)
	go func() { httpDone <- server.Serve(listener) }()
	go func() {
		queueDone <- s.queue.Serve(work, func(err error) { s.report(httpapi.SafeError(err)) })
	}()
	var cause error
	done := 0
	select {
	case <-ctx.Done():
	case cause = <-httpDone:
		done = 1
	case cause = <-queueDone:
		done = 2
	}
	cancel()
	deadline, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if err := server.Shutdown(deadline); err != nil {
		_ = server.Close()
		return errors.Join(cause, err)
	}
	if done != 2 {
		select {
		case <-queueDone:
		case <-deadline.Done():
			return deadline.Err()
		}
	}
	if errors.Is(cause, http.ErrServerClosed) || errors.Is(cause, context.Canceled) {
		return nil
	}
	return cause
}
