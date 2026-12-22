package postgres

// 运行投影与尾水位在同一读视图，不能先取状态再猜事件游标。
const httpRunSQL = `SELECT r.run_id::text,r.task_id,r.attempt_id,r.workflow_id::text,r.version_id::text,
    r.definition_digest,r.manifest_digest,r.purpose,r.state,r.execution_epoch,r.created_at,r.updated_at,
    r.deadline_at,r.result_ref::text,r.failure_code,c.checkpoint_id::text,r.event_seq
FROM workflow_execution.workflow_run r LEFT JOIN LATERAL (
    SELECT c.checkpoint_id FROM workflow_execution.run_checkpoint c
    WHERE c.tenant_id=r.tenant_id AND c.environment_ref=r.environment_ref AND c.run_id=r.run_id
    ORDER BY c.checkpoint_seq DESC LIMIT 1
) c ON true
WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3`

const httpOperationSQL = `SELECT run_id::text,kind,status FROM workflow_execution.run_operation
WHERE tenant_id=$1 AND environment_ref=$2 AND operation_id=$3 AND kind<>'RECONCILE_RESULT'`

// 水位与回放窗口使用同一个只读快照，避免清理并发时错误跳过事件。
const httpEventBoundsSQL = `SELECT r.event_seq,
    coalesce((SELECT min(e.event_seq) FROM workflow_execution.run_event e
        WHERE e.tenant_id=r.tenant_id AND e.environment_ref=r.environment_ref AND e.run_id=r.run_id),0)
FROM workflow_execution.workflow_run r WHERE r.tenant_id=$1 AND r.environment_ref=$2 AND r.run_id=$3`

const httpEventsSQL = `SELECT event_seq,kind,occurred_at,execution_epoch,node_execution_id::text,
    state,failure_code,evidence_ref::text FROM workflow_execution.run_event
WHERE tenant_id=$1 AND environment_ref=$2 AND run_id=$3 AND event_seq>$4
ORDER BY event_seq LIMIT $5`

// 节点只按不可变的创建时刻和记录 ID 排页，不能按会变化的状态或完成时刻排页。
const httpNodesSQL = `SELECT node_execution_id::text,node_id,attempt_no,iteration_path,state,updated_at,
    result_ref::text,failure_code,created_at FROM workflow_execution.node_execution
WHERE tenant_id=$1 AND environment_ref=$2 AND run_id=$3 AND ($4='' OR node_id::text=$4)
  AND ($5::timestamptz IS NULL OR (created_at,node_execution_id)>($5::timestamptz,$6::uuid))
ORDER BY created_at,node_execution_id LIMIT $7`

// 探针只验证六张运行表及关键迁移字段的读取资格；恒假谓词避免扫描业务记录。
// 不把它当作写入授权、外部权威可用或真实对象存储健康的证明。
const httpSchemaSQL = `SELECT
    (SELECT count(resume_checkpoint_id)+count(result_write_started)+count(result_write_digest)
     FROM workflow_execution.workflow_run WHERE false)
    +(SELECT count(*) FROM workflow_execution.node_execution WHERE false)
    +(SELECT count(*) FROM workflow_execution.node_invocation WHERE false)
    +(SELECT count(*) FROM workflow_execution.run_event WHERE false)
    +(SELECT count(*) FROM workflow_execution.run_checkpoint WHERE false)
    +(SELECT count(result_proof_ref) FROM workflow_execution.run_operation WHERE false)`
