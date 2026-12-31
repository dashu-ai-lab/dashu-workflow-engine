package workflowengine

import "dashu-ai/workflow-engine/internal/infrastructure/postgres"

// PostgresCheckpointObjects 保留宿主使用的对象仓名称；实现不依赖 HTTP 或运行事务。
// 对象连接仍须使用独立追加和读取角色，不应复用运行库的连接配置。
type PostgresCheckpointObjects = postgres.CheckpointObjects

// 在装配层验证持久化适配器满足原对象端口，防止分层迁移改变宿主契约。
var _ CheckpointObjects = (*PostgresCheckpointObjects)(nil)

// NewPostgresCheckpointObjects 保留宿主构造入口，不向适配器传递调度器或运行主库。
func NewPostgresCheckpointObjects(
	db LeaseDatabase, scope QueueScope, active string, keys map[string][]byte,
) (*PostgresCheckpointObjects, error) {
	return postgres.NewCheckpointObjects(db, scope.TenantID, scope.EnvironmentRef, active, keys)
}
