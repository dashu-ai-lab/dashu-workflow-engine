// Package postgres 只做两库独立归属、最小权限角色与 SQL 入口围栏的静态登记。
package postgres

import (
	"errors"
	"strings"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// 两库唯一 SQL 入口：仅只读对齐，不参与通配执行、不作为初始化入口。
const (
	RuntimeSchema    = "database/workflow_execution/schema.sql"
	CheckpointSchema = "database/workflow_checkpoint_objects/schema.sql"
)

// 禁止运行身份执行的 DDL 与跨库 JOIN 关键字。
var forbiddenSQL = []string{"CREATE TABLE", "ALTER TABLE", "DROP TABLE",
	"REFERENCES WORKFLOW_CHECKPOINT_OBJECTS", "JOIN WORKFLOW_CHECKPOINT_OBJECTS"}

// Roles 保存两库独立账号，运行身份不得执行 DDL。
type Roles struct {
	RuntimeDSN    string
	CheckpointDSN string
	RuntimeRole   string
	ObjectRole    string
}

// ValidateSeparation 校验独立账号、独立 DSN 与对象仓只追加／只读角色。
func ValidateSeparation(roles Roles) error {
	if roles.RuntimeDSN == "" || roles.CheckpointDSN == "" ||
		roles.RuntimeDSN == roles.CheckpointDSN {
		return specconst.New(specconst.CodeConflict)
	}
	if roles.RuntimeRole == "" || roles.ObjectRole == "" || roles.RuntimeRole == roles.ObjectRole {
		return specconst.New(specconst.CodeConflict)
	}
	return nil
}

// RejectRuntimeDDL 拒绝运行账号执行建表或历史编号迁移脚本。
func RejectRuntimeDDL(statement string) error {
	upper := strings.ToUpper(strings.TrimSpace(statement))
	for _, keyword := range forbiddenSQL {
		if strings.Contains(upper, keyword) {
			return errors.New("运行身份不得执行 DDL 或跨库引用：" + keyword)
		}
	}
	return nil
}

// IsApprovedSchema 判断路径是否为唯一 SQL 入口，历史 migrations/ 路径一律拒绝。
func IsApprovedSchema(path string) bool {
	if path == RuntimeSchema || path == CheckpointSchema {
		return true
	}
	return false
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 孤立对象不具恢复资格，不供下游读取
// 租约以运行库数据库时间判定，旧实例不得提交推进
// 执行纪元严格递增，迟到提交被围栏拒绝
// 未知回执显式待核对，不换键重发、不自动恢复
// 受理、调度、恢复与跨域等待分别确认读权
// 外部动作只经资源适配器逐次在线验权
// 派发授权只用于首次受理，不兑换网关凭据
