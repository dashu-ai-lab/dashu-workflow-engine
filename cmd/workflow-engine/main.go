// Package main 是 dashu-workflow-engine 的单一进程入口。
package main

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 无权威工厂时不启动监听，静态预检与探针不替代依赖就绪。
func main() {
	checkConfig := flag.Bool("check-config", false, "只做静态配置预检")
	checkAssembly := flag.Bool("check-assembly", false, "只做静态装配预检")
	flag.Parse()
	cfg := Load()
	if *checkConfig {
		finish(CheckConfig(cfg))
		return
	}
	if *checkAssembly {
		finish(CheckAssembly(cfg, nil))
		return
	}
	handler, err := assemble(cfg, nil)
	if err != nil {
		finish(err)
		return
	}
	server := &http.Server{Addr: cfg.Listen, Handler: handler}
	finish(server.ListenAndServeTLS(cfg.TLSCert, cfg.TLSKey))
}

// finish 把带码错误同时输出错误码与错误描述，未分类错误按依赖未确认处理。
func finish(err error) {
	if err == nil {
		return
	}
	var coded specconst.CodedError
	if !errors.As(err, &coded) {
		coded = specconst.New(specconst.CodeDependencyUnknown)
	}
	fmt.Fprintf(os.Stderr, "%d %s\n", coded.Code, coded.Message)
	os.Exit(1)
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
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
