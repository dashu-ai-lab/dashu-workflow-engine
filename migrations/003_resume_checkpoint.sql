BEGIN;

-- 恢复后的领取只允许读取权威命令选定的检查点，不从列表猜测最近一份。
ALTER TABLE workflow_execution.run_checkpoint
    ADD CONSTRAINT uk_run_checkpoint_scope UNIQUE (tenant_id, environment_ref, run_id, checkpoint_id);

ALTER TABLE workflow_execution.workflow_run
    ADD COLUMN resume_checkpoint_id uuid,
    ADD CONSTRAINT fk_workflow_run_resume_checkpoint
        FOREIGN KEY (tenant_id, environment_ref, run_id, resume_checkpoint_id)
        REFERENCES workflow_execution.run_checkpoint (tenant_id, environment_ref, run_id, checkpoint_id),
    ADD CONSTRAINT ck_workflow_run_resume_epoch CHECK (resume_checkpoint_id IS NULL OR execution_epoch > 1);

COMMENT ON COLUMN workflow_execution.workflow_run.resume_checkpoint_id IS
    '治理恢复事务选定的原检查点；新执行纪元只从该绑定继续，不按列表或新版本重启';

COMMIT;
