BEGIN;

-- 停止旧调度器后升级；历史写入标记保留，不从现有对象倒推原发送字节。
ALTER TABLE workflow_execution.workflow_run
    ADD COLUMN result_write_digest workflow_execution.digest,
    ADD CONSTRAINT ck_run_result_write_digest CHECK (result_write_digest IS NULL OR result_write_started);
COMMENT ON COLUMN workflow_execution.workflow_run.result_write_digest IS
    '成果出站前记录的原字节摘要；NULL 表示无原始证据，不允许据此对账成功';

ALTER TABLE workflow_execution.run_operation
    DROP CONSTRAINT ck_run_operation_kind,
    ADD COLUMN result_proof_ref workflow_execution.ref,
    ADD CONSTRAINT ck_run_operation_kind CHECK (kind IN ('START','CANCEL','RESUME','RECONCILE_RESULT')),
    ADD CONSTRAINT ck_run_operation_result_proof CHECK (
        (kind = 'RECONCILE_RESULT') = (result_proof_ref IS NOT NULL)
    );
CREATE UNIQUE INDEX uk_run_operation_result_decision
    ON workflow_execution.run_operation (tenant_id, environment_ref, decision_ref)
    WHERE kind = 'RECONCILE_RESULT';
COMMENT ON COLUMN workflow_execution.run_operation.kind IS
    'START、CANCEL、RESUME 或仅内部 RECONCILE_RESULT';
COMMENT ON COLUMN workflow_execution.run_operation.decision_ref IS
    '治理取消、恢复或成果对账决定引用；Start 为空';
COMMENT ON COLUMN workflow_execution.run_operation.result_proof_ref IS
    '受管成果服务不可变提交证明；仅内部对账回执记录，不经公开读接口返回';

COMMIT;
