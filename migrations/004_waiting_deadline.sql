-- 独立运行库按序迁移；维护窗口评估建索引锁与扫描开销。
BEGIN;
CREATE INDEX idx_workflow_run_waiting_deadline ON workflow_execution.workflow_run
    (tenant_id, environment_ref, deadline_at, run_id) WHERE state='WAITING';
COMMENT ON INDEX workflow_execution.idx_workflow_run_waiting_deadline IS '按作用域扫描已到截止的安全暂停运行';
COMMIT;
