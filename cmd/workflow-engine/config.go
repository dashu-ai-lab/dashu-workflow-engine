// Package main 的 config.go 负责 DASHU_WORKFLOW_ 前缀配置的加载与校验。
package main

import (
	"os"
	"strings"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 配置键统一使用 DASHU_WORKFLOW_ 前缀，缺项以带码错误与描述拒绝启动。
const (
	envListen        = "DASHU_WORKFLOW_LISTEN"
	envTLSCert       = "DASHU_WORKFLOW_TLS_CERT"
	envTLSKey        = "DASHU_WORKFLOW_TLS_KEY"
	envRuntimeDSN    = "DASHU_WORKFLOW_RUNTIME_DSN"
	envCheckpointDSN = "DASHU_WORKFLOW_CHECKPOINT_DSN"
	envTenant        = "DASHU_WORKFLOW_TENANT"
	envEnvironment   = "DASHU_WORKFLOW_ENVIRONMENT"
	envWorkScope     = "DASHU_WORKFLOW_WORK_SCOPE"
	envCursorKey     = "DASHU_WORKFLOW_CURSOR_KEY"
	envCheckpointKey = "DASHU_WORKFLOW_CHECKPOINT_ACTIVE_KEY"
	envInstance      = "DASHU_WORKFLOW_INSTANCE"
)

// Config 只保存引用与最小配置，不保存凭据正文。
type Config struct {
	Listen, TLSCert, TLSKey                  string
	RuntimeDSN, CheckpointDSN                string
	Tenant, Environment, WorkScope           string
	CursorKey, CheckpointActiveKey, Instance string
}

// Load 从环境加载配置，前缀之外的键不生效。
func Load() Config {
	return Config{Listen: os.Getenv(envListen), TLSCert: os.Getenv(envTLSCert),
		TLSKey: os.Getenv(envTLSKey), RuntimeDSN: os.Getenv(envRuntimeDSN),
		CheckpointDSN: os.Getenv(envCheckpointDSN), Tenant: os.Getenv(envTenant),
		Environment: os.Getenv(envEnvironment), WorkScope: os.Getenv(envWorkScope),
		CursorKey: os.Getenv(envCursorKey), CheckpointActiveKey: os.Getenv(envCheckpointKey),
		Instance: os.Getenv(envInstance)}
}

// Validate 逐项校验必需配置；TLS/CA、两库独立账号与作用域缺一即拒绝。
func (c Config) Validate() error {
	required := []string{c.Listen, c.TLSCert, c.TLSKey, c.RuntimeDSN, c.CheckpointDSN,
		c.Tenant, c.Environment, c.WorkScope, c.CursorKey, c.CheckpointActiveKey, c.Instance}
	for _, value := range required {
		if strings.TrimSpace(value) == "" {
			return specconst.New(specconst.CodeBadRequest)
		}
	}
	if c.RuntimeDSN == c.CheckpointDSN || sameAccount(c.RuntimeDSN, c.CheckpointDSN) {
		return specconst.New(specconst.CodeConflict)
	}
	if !strings.HasPrefix(c.Listen, "127.0.0.1:") && !strings.HasPrefix(c.Listen, "[::1]:") &&
		(c.TLSCert == "" || c.TLSKey == "") {
		return specconst.New(specconst.CodeBadRequest)
	}
	return nil
}

// sameAccount 比较 DSN 中的账号，禁止两库共享写角色。
func sameAccount(a, b string) bool {
	return accountOf(a) != "" && accountOf(a) == accountOf(b)
}

// accountOf 从 postgres DSN 中取账号，形态不符时返回空串由 Validate 处理。
func accountOf(dsn string) string {
	parts := strings.SplitN(dsn, "://", 2)
	if len(parts) != 2 {
		return ""
	}
	authority := strings.SplitN(parts[1], "@", 2)
	if len(authority) != 2 {
		return ""
	}
	return strings.SplitN(authority[0], ":", 2)[0]
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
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
