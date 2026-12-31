package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"dashu-ai/workflow-engine/internal/application"
)

// NodeProofReader 只能使用运行主库；读副本可能滞后于租约清理和撤销事实。
type NodeProofReader struct{ DB RowQuerier }

// Verify 读取与请求逐项匹配的时点证据；不匹配统一拒绝，不把数据库故障伪装为拒绝。
func (r NodeProofReader) Verify(ctx context.Context, req application.NodeProofRequest,
) (application.NodeProof, error) {
	var proof application.NodeProof
	err := r.DB.QueryRow(ctx, verifyNodeProofSQL,
		req.TenantID, req.EnvironmentRef, req.RunID, req.Epoch,
		req.TaskID, req.AttemptID, req.VersionID, req.NodeExecutionID,
		req.InvocationID, req.AuthorizationRef, req.ResourceVersionRef, req.Action, req.ToolRef, req.Phase,
	).Scan(&proof.ExecutionSubjectRef, &proof.CheckedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return application.NodeProof{}, application.ErrPermission
	}
	if err != nil {
		return application.NodeProof{}, err
	}
	proof.NodeProofRequest = req
	return proof, nil
}

// 在一个一致的主库读视图中核查归属、纪元、租约、新鲜时间与节点调用参数。
// 调用方先申请或兑换，再记录 DISPATCHED，之后才允许为本次上游物理请求核验证明。
// 该读路径不持锁等待外部服务；请求离开数据库后的任何撤权由网关最终权威核验兜底。
const verifyNodeProofSQL = `
WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS checked_at)
SELECT i.execution_subject_ref::text,t.checked_at
FROM workflow_execution.workflow_run r
JOIN workflow_execution.node_execution n USING (tenant_id,environment_ref,run_id,execution_epoch)
JOIN workflow_execution.node_invocation i USING (tenant_id,environment_ref,run_id,node_execution_id,execution_epoch)
CROSS JOIN tick t
WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3 AND r.execution_epoch=$4
  AND r.task_id=$5 AND r.attempt_id=$6 AND r.version_id=$7 AND n.node_execution_id=$8
  AND i.invocation_id=$9 AND i.authorization_ref=$10 AND i.resource_version_ref=$11 AND i.action=$12
  AND i.tool_ref IS NOT DISTINCT FROM NULLIF($13::text,'')
  AND r.state='RUNNING' AND n.state='RUNNING' AND r.lease_owner_ref=i.execution_subject_ref
  AND r.lease_until>t.checked_at AND r.deadline_at>t.checked_at
  AND (($14::text IN ('ISSUE','EXCHANGE') AND i.state='INTENT') OR ($14='VERIFY' AND i.state='DISPATCHED'))`
