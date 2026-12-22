-- 迁移身份在 001–004 后执行：psql -v runtime_role=已创建的专用角色 -f grant_runtime.sql。
-- 专用角色不得拥有对象、超级用户、建库建角色、BYPASSRLS 或继承其他业务权限。
-- 本脚本约束独立运行库对象权限；连接授权、其他 schema 与角色继承由部署方单独控制。
BEGIN;
GRANT USAGE ON SCHEMA workflow_execution TO :"runtime_role";
GRANT USAGE ON DOMAIN workflow_execution.ref, workflow_execution.digest TO :"runtime_role";
GRANT SELECT, INSERT ON workflow_execution.workflow_run, workflow_execution.node_execution,
    workflow_execution.node_invocation, workflow_execution.run_event, workflow_execution.run_checkpoint,
    workflow_execution.run_operation TO :"runtime_role";
-- 只更新运行状态事实，不改写作用域、固定派发输入、版本、调用身份和既有证据对象。
GRANT UPDATE (state, execution_epoch, event_seq, lease_owner_ref, lease_until, result_ref, failure_code,
    updated_at, result_write_started, result_write_digest, resume_checkpoint_id)
    ON workflow_execution.workflow_run TO :"runtime_role";
GRANT UPDATE (state, result_ref, failure_code, updated_at) ON workflow_execution.node_execution TO :"runtime_role";
GRANT UPDATE (state, evidence_ref, updated_at) ON workflow_execution.node_invocation TO :"runtime_role";
COMMIT;
