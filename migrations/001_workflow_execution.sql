-- 仅在独立运行库以迁移身份执行一次；不得在定义库、治理库或现网试跑。
BEGIN;

CREATE SCHEMA workflow_execution;
REVOKE ALL ON SCHEMA workflow_execution FROM PUBLIC;

CREATE DOMAIN workflow_execution.digest AS text
    CHECK (VALUE ~ '^sha256:[0-9a-f]{64}$');
CREATE DOMAIN workflow_execution.ref AS text
    CHECK (octet_length(VALUE) BETWEEN 1 AND 512 AND btrim(VALUE) <> '');

CREATE TABLE workflow_execution.workflow_run (
    run_id uuid CONSTRAINT pk_workflow_run PRIMARY KEY,
    tenant_id workflow_execution.ref NOT NULL,
    environment_ref workflow_execution.ref NOT NULL,
    task_id workflow_execution.ref NOT NULL,
    attempt_id workflow_execution.ref NOT NULL,
    workflow_id uuid NOT NULL,
    version_id uuid NOT NULL,
    definition_digest workflow_execution.digest NOT NULL,
    manifest_digest workflow_execution.digest NOT NULL,
    input_snapshot_ref workflow_execution.ref NOT NULL,
    release_ref workflow_execution.ref,
    budget_ref workflow_execution.ref,
    purpose text NOT NULL,
    state text NOT NULL DEFAULT 'QUEUED',
    execution_epoch bigint NOT NULL DEFAULT 1,
    event_seq bigint NOT NULL DEFAULT 0,
    lease_owner_ref workflow_execution.ref,
    lease_until timestamptz,
    deadline_at timestamptz NOT NULL,
    result_ref workflow_execution.ref,
    failure_code integer,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uk_workflow_run_scope UNIQUE (tenant_id, environment_ref, run_id),
    CONSTRAINT uk_workflow_run_attempt UNIQUE (tenant_id, environment_ref, task_id, attempt_id),
    CONSTRAINT uk_workflow_run_fingerprint UNIQUE (tenant_id, environment_ref, run_id, definition_digest),
    CONSTRAINT ck_workflow_run_purpose CHECK (
        (purpose = 'RELEASE' AND release_ref IS NOT NULL) OR (purpose = 'DEBUG' AND release_ref IS NULL)
    ),
    CONSTRAINT ck_workflow_run_state CHECK (
        state IN ('QUEUED','RUNNING','WAITING','CANCELLING','CANCELLED','SUCCEEDED','FAILED','RECOVERY_REQUIRED')
    ),
    CONSTRAINT ck_workflow_run_epoch_seq CHECK (execution_epoch > 0 AND event_seq >= 0),
    CONSTRAINT ck_workflow_run_lease CHECK (
        (lease_owner_ref IS NULL) = (lease_until IS NULL)
        AND (lease_until IS NULL OR lease_until <= deadline_at)
    ),
    CONSTRAINT ck_workflow_run_failure_code CHECK (failure_code IS NULL OR failure_code BETWEEN 400000 AND 599999),
    CONSTRAINT ck_workflow_run_times CHECK (deadline_at > created_at AND updated_at >= created_at)
);

CREATE TABLE workflow_execution.node_execution (
    node_execution_id uuid CONSTRAINT pk_node_execution PRIMARY KEY,
    tenant_id workflow_execution.ref NOT NULL,
    environment_ref workflow_execution.ref NOT NULL,
    run_id uuid NOT NULL,
    node_id workflow_execution.ref NOT NULL,
    iteration_path text[] NOT NULL DEFAULT '{}',
    attempt_no integer NOT NULL,
    execution_epoch bigint NOT NULL,
    state text NOT NULL,
    result_ref workflow_execution.ref,
    failure_code integer,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT fk_node_execution_run FOREIGN KEY (tenant_id, environment_ref, run_id)
        REFERENCES workflow_execution.workflow_run (tenant_id, environment_ref, run_id),
    CONSTRAINT uk_node_execution_scope UNIQUE (tenant_id, environment_ref, run_id, node_execution_id),
    CONSTRAINT uk_node_execution_epoch UNIQUE (tenant_id, environment_ref, run_id, node_execution_id, execution_epoch),
    CONSTRAINT uk_node_execution_attempt UNIQUE (tenant_id, environment_ref, run_id, node_id, iteration_path, attempt_no),
    CONSTRAINT ck_node_execution_coordinates CHECK (
        attempt_no > 0 AND execution_epoch > 0 AND cardinality(iteration_path) <= 32
        AND pg_column_size(iteration_path) <= 768
        AND CASE WHEN cardinality(iteration_path) = 0 THEN true
                 WHEN array_ndims(iteration_path) = 1 AND array_lower(iteration_path, 1) = 1
                 THEN array_position(iteration_path, NULL) IS NULL
                 ELSE false END
    ),
    CONSTRAINT ck_node_execution_state CHECK (
        state IN ('PENDING','RUNNING','WAITING','SKIPPED','SUCCEEDED','FAILED','CANCELLED','RECOVERY_REQUIRED')
    ),
    CONSTRAINT ck_node_execution_failure CHECK (failure_code IS NULL OR failure_code BETWEEN 400000 AND 599999),
    CONSTRAINT ck_node_execution_times CHECK (updated_at >= created_at)
);

CREATE TABLE workflow_execution.node_invocation (
    invocation_id workflow_execution.ref CONSTRAINT pk_node_invocation PRIMARY KEY,
    authorization_ref workflow_execution.ref NOT NULL,
    tenant_id workflow_execution.ref NOT NULL,
    environment_ref workflow_execution.ref NOT NULL,
    run_id uuid NOT NULL,
    node_execution_id uuid NOT NULL,
    execution_epoch bigint NOT NULL,
    execution_subject_ref workflow_execution.ref NOT NULL,
    resource_version_ref workflow_execution.ref NOT NULL,
    action workflow_execution.ref NOT NULL,
    tool_ref workflow_execution.ref,
    request_digest workflow_execution.digest NOT NULL,
    idempotency_key workflow_execution.ref NOT NULL,
    state text NOT NULL,
    evidence_ref workflow_execution.ref,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT fk_node_invocation_node FOREIGN KEY (tenant_id, environment_ref, run_id, node_execution_id, execution_epoch)
        REFERENCES workflow_execution.node_execution (
            tenant_id, environment_ref, run_id, node_execution_id, execution_epoch
        ),
    CONSTRAINT uk_node_invocation_authorization UNIQUE (tenant_id, environment_ref, authorization_ref),
    CONSTRAINT uk_node_invocation_key UNIQUE (tenant_id, environment_ref, run_id, node_execution_id, idempotency_key),
    CONSTRAINT ck_node_invocation_state CHECK (
        state IN ('INTENT','DISPATCHED','NOT_SENT','CONFIRMED','RECOVERY_REQUIRED')
    ),
    CONSTRAINT ck_node_invocation_evidence CHECK (
        state NOT IN ('NOT_SENT','CONFIRMED') OR evidence_ref IS NOT NULL
    ),
    CONSTRAINT ck_node_invocation_times CHECK (updated_at >= created_at)
);

CREATE TABLE workflow_execution.run_event (
    tenant_id workflow_execution.ref NOT NULL,
    environment_ref workflow_execution.ref NOT NULL,
    run_id uuid NOT NULL,
    event_seq bigint NOT NULL,
    execution_epoch bigint NOT NULL,
    node_execution_id uuid,
    kind text NOT NULL,
    state text,
    failure_code integer,
    evidence_ref workflow_execution.ref,
    occurred_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_run_event PRIMARY KEY (tenant_id, environment_ref, run_id, event_seq),
    CONSTRAINT fk_run_event_run FOREIGN KEY (tenant_id, environment_ref, run_id)
        REFERENCES workflow_execution.workflow_run (tenant_id, environment_ref, run_id),
    CONSTRAINT fk_run_event_node FOREIGN KEY (tenant_id, environment_ref, run_id, node_execution_id)
        REFERENCES workflow_execution.node_execution (tenant_id, environment_ref, run_id, node_execution_id),
    CONSTRAINT ck_run_event_coordinates CHECK (event_seq > 0 AND execution_epoch > 0),
    CONSTRAINT ck_run_event_shape CHECK (
        (kind = 'RUN_STATE' AND state IS NOT NULL AND node_execution_id IS NULL)
        OR (kind = 'NODE_STATE' AND state IS NOT NULL AND node_execution_id IS NOT NULL)
        OR (kind IN ('CHECKPOINT','RESULT_AVAILABLE') AND state IS NULL AND evidence_ref IS NOT NULL)
    ),
    CONSTRAINT ck_run_event_failure CHECK (failure_code IS NULL OR failure_code BETWEEN 400000 AND 599999)
);

CREATE TABLE workflow_execution.run_checkpoint (
    checkpoint_id uuid CONSTRAINT pk_run_checkpoint PRIMARY KEY,
    tenant_id workflow_execution.ref NOT NULL,
    environment_ref workflow_execution.ref NOT NULL,
    run_id uuid NOT NULL,
    checkpoint_seq bigint NOT NULL,
    execution_epoch bigint NOT NULL,
    definition_digest workflow_execution.digest NOT NULL,
    engine_state_ref workflow_execution.ref NOT NULL,
    engine_state_digest workflow_execution.digest NOT NULL,
    engine_schema_version workflow_execution.ref NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT fk_run_checkpoint_run FOREIGN KEY (tenant_id, environment_ref, run_id, definition_digest)
        REFERENCES workflow_execution.workflow_run (tenant_id, environment_ref, run_id, definition_digest),
    CONSTRAINT uk_run_checkpoint_seq UNIQUE (tenant_id, environment_ref, run_id, checkpoint_seq),
    CONSTRAINT ck_run_checkpoint_coordinates CHECK (checkpoint_seq > 0 AND execution_epoch > 0)
);

CREATE TABLE workflow_execution.run_operation (
    operation_id uuid CONSTRAINT pk_run_operation PRIMARY KEY,
    tenant_id workflow_execution.ref NOT NULL,
    environment_ref workflow_execution.ref NOT NULL,
    run_id uuid NOT NULL,
    caller_ref workflow_execution.ref NOT NULL,
    kind text NOT NULL,
    idempotency_key workflow_execution.ref NOT NULL,
    request_digest workflow_execution.digest NOT NULL,
    decision_ref workflow_execution.ref,
    status text NOT NULL,
    http_status integer NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT fk_run_operation_run FOREIGN KEY (tenant_id, environment_ref, run_id)
        REFERENCES workflow_execution.workflow_run (tenant_id, environment_ref, run_id),
    CONSTRAINT uk_run_operation_key UNIQUE (tenant_id, environment_ref, caller_ref, kind, idempotency_key),
    CONSTRAINT ck_run_operation_kind CHECK (kind IN ('START','CANCEL','RESUME')),
    CONSTRAINT ck_run_operation_decision CHECK ((kind = 'START') = (decision_ref IS NULL)),
    CONSTRAINT ck_run_operation_status CHECK (
        (status = 'ACCEPTED' AND http_status = 202)
        OR (kind = 'CANCEL' AND status = 'NOOP' AND http_status = 200)
    )
);

CREATE UNIQUE INDEX uk_run_operation_resume_decision
    ON workflow_execution.run_operation (tenant_id, environment_ref, decision_ref)
    WHERE kind = 'RESUME';
CREATE INDEX idx_workflow_run_runnable
    ON workflow_execution.workflow_run (tenant_id, environment_ref, state, lease_until, created_at, run_id)
    WHERE state IN ('QUEUED','RUNNING','CANCELLING');
CREATE INDEX idx_node_execution_page
    ON workflow_execution.node_execution (tenant_id, environment_ref, run_id, created_at, node_execution_id);
CREATE INDEX idx_node_invocation_reconcile
    ON workflow_execution.node_invocation (tenant_id, environment_ref, updated_at, invocation_id)
    WHERE state IN ('DISPATCHED','RECOVERY_REQUIRED');
CREATE INDEX idx_run_event_node
    ON workflow_execution.run_event (tenant_id, environment_ref, run_id, node_execution_id)
    WHERE node_execution_id IS NOT NULL;
CREATE INDEX idx_run_operation_run
    ON workflow_execution.run_operation (tenant_id, environment_ref, run_id, created_at, operation_id);

COMMENT ON SCHEMA workflow_execution IS '开悟引擎独立运行域；不含根任务、审批、凭据或额度账本';
COMMENT ON DOMAIN workflow_execution.digest IS '带算法标识的小写 SHA-256 摘要';
COMMENT ON DOMAIN workflow_execution.ref IS '有界非空不透明业务引用，不存凭据或业务正文';
COMMENT ON TABLE workflow_execution.workflow_run IS '每次可信任务派发尝试的一条运行';
COMMENT ON COLUMN workflow_execution.workflow_run.run_id IS '应用生成的稳定运行 UUID';
COMMENT ON COLUMN workflow_execution.workflow_run.tenant_id IS '从可信上下文获得的租户引用';
COMMENT ON COLUMN workflow_execution.workflow_run.environment_ref IS '从可信上下文获得的环境引用';
COMMENT ON COLUMN workflow_execution.workflow_run.task_id IS '治理根任务引用；不跨库建外键';
COMMENT ON COLUMN workflow_execution.workflow_run.attempt_id IS '治理派发尝试引用';
COMMENT ON COLUMN workflow_execution.workflow_run.workflow_id IS 'Definition 定义 UUID';
COMMENT ON COLUMN workflow_execution.workflow_run.version_id IS 'Definition 封存版本 UUID';
COMMENT ON COLUMN workflow_execution.workflow_run.definition_digest IS '已锁定执行 DSL 摘要';
COMMENT ON COLUMN workflow_execution.workflow_run.manifest_digest IS '已锁定依赖清单摘要';
COMMENT ON COLUMN workflow_execution.workflow_run.input_snapshot_ref IS '获授权的固定输入快照引用';
COMMENT ON COLUMN workflow_execution.workflow_run.release_ref IS '环境激活引用；调试为空';
COMMENT ON COLUMN workflow_execution.workflow_run.budget_ref IS '受管预算引用；无预算约束时为空';
COMMENT ON COLUMN workflow_execution.workflow_run.purpose IS 'DEBUG 调试或 RELEASE 正式';
COMMENT ON COLUMN workflow_execution.workflow_run.state IS '引擎运行状态，不是任务中心业务状态';
COMMENT ON COLUMN workflow_execution.workflow_run.execution_epoch IS '当前执行纪元，写入须按原纪元护栏核对';
COMMENT ON COLUMN workflow_execution.workflow_run.event_seq IS '事务内更新的已提交事件水位';
COMMENT ON COLUMN workflow_execution.workflow_run.lease_owner_ref IS '当前执行者工作负载；无租约为空';
COMMENT ON COLUMN workflow_execution.workflow_run.lease_until IS '租约到期 UTC 时刻；不得晚于运行截止';
COMMENT ON COLUMN workflow_execution.workflow_run.deadline_at IS '运行截止 UTC 时刻';
COMMENT ON COLUMN workflow_execution.workflow_run.result_ref IS '受管成果引用；就绪前为空';
COMMENT ON COLUMN workflow_execution.workflow_run.failure_code IS '登记的数字失败码；按权威码表校验';
COMMENT ON COLUMN workflow_execution.workflow_run.created_at IS '首次受理提交时刻';
COMMENT ON COLUMN workflow_execution.workflow_run.updated_at IS '最近权威更新时刻，由写事务维护';
COMMENT ON TABLE workflow_execution.node_execution IS '同运行、子图路径、节点和尝试的一次执行';
COMMENT ON COLUMN workflow_execution.node_execution.node_execution_id IS '应用生成的节点执行 UUID';
COMMENT ON COLUMN workflow_execution.node_execution.tenant_id IS '同运行租户';
COMMENT ON COLUMN workflow_execution.node_execution.environment_ref IS '同运行环境';
COMMENT ON COLUMN workflow_execution.node_execution.run_id IS '所属运行';
COMMENT ON COLUMN workflow_execution.node_execution.node_id IS 'DSL 节点标识';
COMMENT ON COLUMN workflow_execution.node_execution.iteration_path IS '稳定子图及迭代路径，顶层为空数组';
COMMENT ON COLUMN workflow_execution.node_execution.attempt_no IS '正整数尝试序号';
COMMENT ON COLUMN workflow_execution.node_execution.execution_epoch IS '节点归属纪元，历史行保留原值';
COMMENT ON COLUMN workflow_execution.node_execution.state IS '节点执行状态';
COMMENT ON COLUMN workflow_execution.node_execution.result_ref IS '受控输出引用，不含正文';
COMMENT ON COLUMN workflow_execution.node_execution.failure_code IS '登记数字失败码或空';
COMMENT ON COLUMN workflow_execution.node_execution.created_at IS '节点记录创建 UTC 时刻';
COMMENT ON COLUMN workflow_execution.node_execution.updated_at IS '节点最近变更 UTC 时刻';
COMMENT ON TABLE workflow_execution.node_invocation IS '一条有独立调用键的物理调用意图或可信证据';
COMMENT ON COLUMN workflow_execution.node_invocation.invocation_id IS '原物理调用去重及对账引用';
COMMENT ON COLUMN workflow_execution.node_invocation.authorization_ref IS '引擎节点意图证明引用，不是凭据';
COMMENT ON COLUMN workflow_execution.node_invocation.tenant_id IS '同节点租户';
COMMENT ON COLUMN workflow_execution.node_invocation.environment_ref IS '同节点环境';
COMMENT ON COLUMN workflow_execution.node_invocation.run_id IS '所属运行';
COMMENT ON COLUMN workflow_execution.node_invocation.node_execution_id IS '所属节点尝试';
COMMENT ON COLUMN workflow_execution.node_invocation.execution_epoch IS '意图所属纪元，必须等于节点纪元';
COMMENT ON COLUMN workflow_execution.node_invocation.execution_subject_ref IS '受信调用持有者引用';
COMMENT ON COLUMN workflow_execution.node_invocation.resource_version_ref IS '确切纳管资源版本引用';
COMMENT ON COLUMN workflow_execution.node_invocation.action IS '确切资源动作';
COMMENT ON COLUMN workflow_execution.node_invocation.tool_ref IS 'MCP 工具引用；其它资源可为空';
COMMENT ON COLUMN workflow_execution.node_invocation.request_digest IS '规范化物理调用参数摘要';
COMMENT ON COLUMN workflow_execution.node_invocation.idempotency_key IS '受管调用的原去重键';
COMMENT ON COLUMN workflow_execution.node_invocation.state IS '意图、派发与未知结果状态；不代表计量结算';
COMMENT ON COLUMN workflow_execution.node_invocation.evidence_ref IS '证明确认或未发送的权威引用';
COMMENT ON COLUMN workflow_execution.node_invocation.created_at IS '调用意图入库 UTC 时刻';
COMMENT ON COLUMN workflow_execution.node_invocation.updated_at IS '证据或状态更新 UTC 时刻';
COMMENT ON TABLE workflow_execution.run_event IS '运行内有序、只追加的脱敏事件';
COMMENT ON COLUMN workflow_execution.run_event.tenant_id IS '同运行租户';
COMMENT ON COLUMN workflow_execution.run_event.environment_ref IS '同运行环境';
COMMENT ON COLUMN workflow_execution.run_event.run_id IS '事件所属运行';
COMMENT ON COLUMN workflow_execution.run_event.event_seq IS '运行内递增序号';
COMMENT ON COLUMN workflow_execution.run_event.execution_epoch IS '发生时执行纪元';
COMMENT ON COLUMN workflow_execution.run_event.node_execution_id IS '节点事件的受控节点执行引用';
COMMENT ON COLUMN workflow_execution.run_event.kind IS '事件类别，不保存任意 JSON 正文';
COMMENT ON COLUMN workflow_execution.run_event.state IS '状态类事件的脱敏状态';
COMMENT ON COLUMN workflow_execution.run_event.failure_code IS '登记数字失败码或空';
COMMENT ON COLUMN workflow_execution.run_event.evidence_ref IS '受管证据引用，不代表读权限';
COMMENT ON COLUMN workflow_execution.run_event.occurred_at IS '事件发生 UTC 时刻';
COMMENT ON COLUMN workflow_execution.run_event.recorded_at IS '事件写入 UTC 时刻';
COMMENT ON TABLE workflow_execution.run_checkpoint IS '绑定固定定义和捕获纪元的不可变恢复点';
COMMENT ON COLUMN workflow_execution.run_checkpoint.checkpoint_id IS '应用生成的检查点 UUID';
COMMENT ON COLUMN workflow_execution.run_checkpoint.tenant_id IS '同运行租户';
COMMENT ON COLUMN workflow_execution.run_checkpoint.environment_ref IS '同运行环境';
COMMENT ON COLUMN workflow_execution.run_checkpoint.run_id IS '检查点所属运行';
COMMENT ON COLUMN workflow_execution.run_checkpoint.checkpoint_seq IS '运行内检查点序号，独立于事件序号';
COMMENT ON COLUMN workflow_execution.run_checkpoint.execution_epoch IS '捕获纪元，恢复不覆盖该值';
COMMENT ON COLUMN workflow_execution.run_checkpoint.definition_digest IS '原定义摘要，组合外键拒绝错绑';
COMMENT ON COLUMN workflow_execution.run_checkpoint.engine_state_ref IS '不透明状态对象引用，不存变量正文';
COMMENT ON COLUMN workflow_execution.run_checkpoint.engine_state_digest IS '状态对象摘要，恢复前检查';
COMMENT ON COLUMN workflow_execution.run_checkpoint.engine_schema_version IS '内部恢复编码版本';
COMMENT ON COLUMN workflow_execution.run_checkpoint.created_at IS '捕获入库 UTC 时刻';
COMMENT ON TABLE workflow_execution.run_operation IS '引擎命令的原始受理回执和幂等索引';
COMMENT ON COLUMN workflow_execution.run_operation.operation_id IS '引擎命令 UUID，不是治理操作 ID';
COMMENT ON COLUMN workflow_execution.run_operation.tenant_id IS '同运行租户';
COMMENT ON COLUMN workflow_execution.run_operation.environment_ref IS '同运行环境';
COMMENT ON COLUMN workflow_execution.run_operation.run_id IS '命令目标运行';
COMMENT ON COLUMN workflow_execution.run_operation.caller_ref IS '受信、稳定业务调用方引用';
COMMENT ON COLUMN workflow_execution.run_operation.kind IS 'START、CANCEL 或 RESUME';
COMMENT ON COLUMN workflow_execution.run_operation.idempotency_key IS '原命令幂等键';
COMMENT ON COLUMN workflow_execution.run_operation.request_digest IS '规范化业务请求摘要，不包含凭据';
COMMENT ON COLUMN workflow_execution.run_operation.decision_ref IS '治理取消或恢复决定引用；Start 为空';
COMMENT ON COLUMN workflow_execution.run_operation.status IS '原回执状态，不表示运行结果';
COMMENT ON COLUMN workflow_execution.run_operation.http_status IS '重放返回的原 HTTP 状态';
COMMENT ON COLUMN workflow_execution.run_operation.created_at IS '命令回执提交时刻';

COMMIT;
