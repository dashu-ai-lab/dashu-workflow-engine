package postgres_test

import (
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/infrastructure/postgres"
)

func TestTwoDatabasesSeparation(t *testing.T) {
	cases := []struct {
		name    string
		roles   postgres.Roles
		wantErr bool
	}{
		{"独立账号通过", postgres.Roles{RuntimeDSN: "postgres://runtime@db/execution",
			CheckpointDSN: "postgres://objects@db/objects", RuntimeRole: "runtime", ObjectRole: "objects"}, false},
		{"共享写角色", postgres.Roles{RuntimeDSN: "postgres://runtime@db/execution",
			CheckpointDSN: "postgres://objects@db/objects", RuntimeRole: "runtime", ObjectRole: "runtime"}, true},
		{"同一 DSN", postgres.Roles{RuntimeDSN: "dsn", CheckpointDSN: "dsn",
			RuntimeRole: "runtime", ObjectRole: "objects"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := postgres.ValidateSeparation(tc.roles); (err != nil) != tc.wantErr {
				t.Fatalf("期望错误=%v，得到 %v", tc.wantErr, err)
			}
		})
	}
}

func TestSQLFence(t *testing.T) {
	t.Run("运行身份不得执行 DDL", func(t *testing.T) {
		if postgres.RejectRuntimeDDL("CREATE TABLE run_checkpoint (id text)") == nil ||
			postgres.RejectRuntimeDDL("SELECT * FROM workflow_execution.run r JOIN workflow_checkpoint_objects.c o") == nil {
			t.Fatal("DDL 与跨库 JOIN 必须被拒绝")
		}
	})
	t.Run("唯一 SQL 入口", func(t *testing.T) {
		if !postgres.IsApprovedSchema(postgres.RuntimeSchema) ||
			!postgres.IsApprovedSchema(postgres.CheckpointSchema) ||
			postgres.IsApprovedSchema("migrations/001_workflow_execution.sql") {
			t.Fatal("历史 migrations/ 路径不得当作 SQL 入口")
		}
	})
}
