BEGIN;

-- 升级前必须停止旧调度器；旧版本写成果前不登记意图。
ALTER TABLE workflow_execution.workflow_run
    ADD COLUMN result_write_started boolean NOT NULL DEFAULT false;

-- 不能证明升级前的非排队运行没有写过成果，保守要求按原运行查证。
UPDATE workflow_execution.workflow_run
SET result_write_started = true
WHERE state IN ('RUNNING','WAITING','CANCELLING','RECOVERY_REQUIRED') OR (state = 'QUEUED' AND execution_epoch > 1);

COMMENT ON COLUMN workflow_execution.workflow_run.result_write_started IS
    '成果写入已获准开始或旧执行无法排除写入；不等于成功，未经对账不得自动重写或清除';

CREATE INDEX idx_workflow_run_queued_deadline
    ON workflow_execution.workflow_run (tenant_id, environment_ref, deadline_at, run_id)
    WHERE state = 'QUEUED' AND lease_until IS NULL;

COMMIT;
