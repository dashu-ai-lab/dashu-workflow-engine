-- 仅用于已执行 001 迁移的空白测试库；所有样例记录回滚。
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = workflow_execution, pg_catalog;

CREATE FUNCTION pg_temp.expect_failure(sql_text text, expected text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE actual text;
BEGIN
    EXECUTE sql_text;
    RAISE EXCEPTION '预期拒绝 %，实际写入成功', expected;
EXCEPTION WHEN integrity_constraint_violation THEN
    GET STACKED DIAGNOSTICS actual = CONSTRAINT_NAME;
    IF actual <> expected THEN RAISE EXCEPTION '预期 %，实际 %', expected, actual; END IF;
END;
$$;

INSERT INTO workflow_run (
    run_id, tenant_id, environment_ref, task_id, attempt_id, workflow_id, version_id,
    definition_digest, manifest_digest, input_snapshot_ref, purpose, deadline_at
) VALUES (
    '00000000-0000-4000-8000-000000000001', 'tenant', 'dev', 'task', 'attempt',
    '00000000-0000-4000-8000-000000000002', '00000000-0000-4000-8000-000000000003',
    'sha256:' || repeat('a', 64), 'sha256:' || repeat('b', 64), 'snapshot', 'DEBUG', now() + interval '1 hour'
);

SELECT pg_temp.expect_failure($q$
    INSERT INTO workflow_run (
        run_id, tenant_id, environment_ref, task_id, attempt_id, workflow_id, version_id,
        definition_digest, manifest_digest, input_snapshot_ref, purpose, deadline_at
    ) SELECT '00000000-0000-4000-8000-000000000009', tenant_id, environment_ref, task_id, attempt_id,
             workflow_id, version_id, definition_digest, manifest_digest, input_snapshot_ref, purpose, deadline_at
      FROM workflow_run
$q$, 'uk_workflow_run_attempt');
SELECT pg_temp.expect_failure($q$UPDATE workflow_run SET purpose = 'RELEASE'$q$, 'ck_workflow_run_purpose');
SELECT pg_temp.expect_failure($q$UPDATE workflow_run SET lease_owner_ref = 'owner'$q$, 'ck_workflow_run_lease');

INSERT INTO node_execution (
    node_execution_id, tenant_id, environment_ref, run_id, node_id, attempt_no, execution_epoch, state
) SELECT '00000000-0000-4000-8000-000000000004', tenant_id, environment_ref, run_id, 'lookup', 1, 1, 'RUNNING'
  FROM workflow_run;
SELECT pg_temp.expect_failure($q$UPDATE node_execution SET environment_ref = 'other'$q$, 'fk_node_execution_run');
SELECT pg_temp.expect_failure($q$UPDATE node_execution SET iteration_path = ARRAY[['a'],['b']]$q$,
                              'ck_node_execution_coordinates');

INSERT INTO node_invocation (
    invocation_id, authorization_ref, tenant_id, environment_ref, run_id, node_execution_id, execution_epoch,
    execution_subject_ref, resource_version_ref, action, tool_ref, request_digest, idempotency_key, state
) SELECT 'call', 'node-proof', tenant_id, environment_ref, run_id, node_execution_id, execution_epoch,
         'engine-instance', 'resource-v2', 'get_order', 'get_order', 'sha256:' || repeat('c', 64), 'original', 'INTENT'
  FROM node_execution;
SELECT pg_temp.expect_failure($q$UPDATE node_invocation SET execution_epoch = 2$q$, 'fk_node_invocation_node');
SELECT pg_temp.expect_failure($q$UPDATE node_invocation SET state = 'CONFIRMED'$q$, 'ck_node_invocation_evidence');
UPDATE node_invocation SET state = 'RECOVERY_REQUIRED';

-- 通过同一事务递增水位并追加事件，重复序号不能覆盖原事件。
WITH marked AS (
    UPDATE workflow_run SET event_seq = event_seq + 1 RETURNING *
)
INSERT INTO run_event (tenant_id, environment_ref, run_id, event_seq, execution_epoch, kind, state, occurred_at)
SELECT tenant_id, environment_ref, run_id, event_seq, execution_epoch, 'RUN_STATE', 'QUEUED', now() FROM marked;
SELECT pg_temp.expect_failure($q$INSERT INTO run_event SELECT * FROM run_event$q$, 'pk_run_event');

INSERT INTO run_checkpoint (
    checkpoint_id, tenant_id, environment_ref, run_id, checkpoint_seq, execution_epoch,
    definition_digest, engine_state_ref, engine_state_digest, engine_schema_version
) SELECT '00000000-0000-4000-8000-000000000005', tenant_id, environment_ref, run_id, 1, 1,
         definition_digest, 'state-v1', 'sha256:' || repeat('d', 64), '1' FROM workflow_run;
SELECT pg_temp.expect_failure($q$UPDATE run_checkpoint SET definition_digest = 'sha256:' || repeat('e', 64)$q$,
                              'fk_run_checkpoint_run');

INSERT INTO run_operation (
    operation_id, tenant_id, environment_ref, run_id, caller_ref, kind, idempotency_key, request_digest,
    decision_ref, status, http_status
) SELECT '00000000-0000-4000-8000-000000000006', tenant_id, environment_ref, run_id, 'governance', 'RESUME',
         'once', 'sha256:' || repeat('f', 64), 'resume-decision', 'ACCEPTED', 202 FROM workflow_run;
SELECT pg_temp.expect_failure($q$
    INSERT INTO run_operation (operation_id, tenant_id, environment_ref, run_id, caller_ref, kind, idempotency_key,
                               request_digest, decision_ref, status, http_status)
    SELECT '00000000-0000-4000-8000-000000000007', tenant_id, environment_ref, run_id, caller_ref, kind,
           'different-key', request_digest, decision_ref, status, http_status FROM run_operation
$q$, 'uk_run_operation_resume_decision');
SELECT pg_temp.expect_failure($q$
    INSERT INTO run_operation (operation_id, tenant_id, environment_ref, run_id, caller_ref, kind, idempotency_key,
                               request_digest, decision_ref, status, http_status)
    SELECT '00000000-0000-4000-8000-000000000008', tenant_id, environment_ref, run_id, caller_ref, kind,
           idempotency_key, request_digest, 'other-decision', status, http_status FROM run_operation
$q$, 'uk_run_operation_key');

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns c
        WHERE c.table_schema = 'workflow_execution'
          AND col_description(to_regclass(format('%I.%I', c.table_schema, c.table_name)), c.ordinal_position) IS NULL
    ) THEN RAISE EXCEPTION '运行库存在未说明用途的字段'; END IF;
END;
$$;
ROLLBACK;
