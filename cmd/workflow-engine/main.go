package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	engine "kaiwu-ai/workflow-engine"

	"github.com/jackc/pgx/v5/pgxpool"
)

// authorityFactory 只注入上游权威端口。运行主库、对象库和日志由宿主配置，不能由上游替换。
type authorityFactory func(context.Context, engine.QueueScope) (engine.ServiceDependencies, error)

// 部署适配器完成后由部署构建显式接线；默认二进制没有测试替身或默认放行权威。
var deploymentAuthorities authorityFactory

var errMissingAuthorities = errors.New("未装配生产权威适配器，拒绝启动")

func main() { os.Exit(entry(os.Args[1:], os.Getenv, os.Stdout, os.Stderr, deploymentAuthorities)) }

// entry 仅允许显式选择静态检查或装配预检；前者不联网，后者与启动共用依赖。
func entry(args []string, env func(string) string, out, stderr io.Writer, factory authorityFactory) int {
	check := len(args) == 1 && args[0] == "--check-config"
	assembly := len(args) == 1 && args[0] == "--check-assembly"
	if !check && !assembly && len(args) != 0 {
		fmt.Fprintln(stderr, "用法：workflow-engine [--check-config | --check-assembly]")
		return 2
	}
	if !check && factory == nil {
		fmt.Fprintln(stderr, errMissingAuthorities)
		return 1
	}
	c, err := readConfig(env)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if check {
		fmt.Fprintln(out, "静态配置校验通过；未联网，不代表服务就绪")
		return 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if assembly {
		if err := checkAssembly(ctx, c, factory, stderr); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		fmt.Fprintln(out, "WORKFLOW_ENGINE_ASSEMBLY_READY=1 | 装配预检通过；未监听，未启动队列")
		return 0
	}
	if err := runProcess(ctx, c, factory, stderr); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runProcess(ctx context.Context, c config, factory authorityFactory, stderr io.Writer) error {
	return withService(ctx, c, factory, stderr, func(service *engine.Service) error {
		return serveProcess(ctx, c, service)
	})
}

// checkAssembly 只查询依赖可用性，即使监听端口被占用也不争用端口。
func checkAssembly(ctx context.Context, c config, factory authorityFactory, stderr io.Writer) error {
	return withService(ctx, c, factory, stderr, func(service *engine.Service) error {
		return service.CheckReady(ctx)
	})
}

// withService 统一存储与权威装配，并限制连接池寿命；缺依赖时不会进入预检或正式监听。
func withService(ctx context.Context, c config, factory authorityFactory, stderr io.Writer,
	use func(*engine.Service) error,
) error {
	if factory == nil {
		return errMissingAuthorities
	}
	setup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	d, err := factory(setup, c.options.QueueScope)
	if err != nil || setup.Err() != nil || d.Ready == nil || d.HTTPAuth == nil || d.Dispatch == nil ||
		d.Cancel == nil || d.Resume == nil || d.Source == nil || d.Results == nil {
		return errMissingAuthorities
	}
	// 不接收权威工厂可能附带的连接、对象仓或日志回调，确保设施权限由宿主掌握。
	runtime, err := pgxpool.NewWithConfig(ctx, c.runtime)
	if err != nil {
		return engine.ErrStoreUnavailable
	}
	defer runtime.Close()
	objects, err := pgxpool.NewWithConfig(ctx, c.object)
	if err != nil {
		return engine.ErrStoreUnavailable
	}
	defer objects.Close()
	checkpoints, err := engine.NewPostgresCheckpointObjects(
		objects, c.options.QueueScope, c.activeKey, c.checkpointKeys,
	)
	if err != nil {
		return invalid("CHECKPOINT_KEYS / CHECKPOINT_ACTIVE_KEY")
	}
	d.DB, d.Checkpoints = runtime, checkpoints
	// 日志仅使用引擎已归类的固定错误，不记录任务正文、票据或 DSN。
	d.QueueError = func(err error) { fmt.Fprintln(stderr, "后台运行：", err) }
	service, err := engine.NewService(c.options, d)
	if err != nil {
		return errors.New("运行组件装配不完整")
	}
	cancel()
	return use(service)
}

// 关闭信号由 Service 同时传递给 HTTP 和队列；停机不会被解释为业务取消。
func serveProcess(ctx context.Context, c config, service *engine.Service) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", c.addr)
	if err != nil {
		return errors.New("无法建立工作流监听")
	}
	defer listener.Close()
	switch err := service.Serve(ctx, listener, c.tls); {
	case err == nil:
		return nil
	case errors.Is(err, engine.ErrAuthorityUnavailable), errors.Is(err, engine.ErrStoreUnavailable):
		return err
	default:
		return errors.New("工作流进程未能正常启动或退出")
	}
}
