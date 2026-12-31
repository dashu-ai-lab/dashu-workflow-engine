-- 大树工作流引擎运行库空库基线（评审稿，非冻结）：逻辑库 workflow-execution / 库名与 Schema workflow_execution。
-- 文件名统一为 schema.sql；代码目录按库名 workflow_execution/ 隔离，正式空库入口为 database/dashu-workflow-engine/workflow-execution/workflow_execution.sql。
-- 依据：大树总体技术方案 V3.5 §11、大树工作流引擎技术方案-正式版-V1.0 §5.2/§5.4/§5.6.2/§7.2/§7.4、大树 Workflow Engine API 接口详细设计-正式版 V1.0 §1/§1.1/§2.1/§4.9C、数据库设计规范 V1.1，以及 openspec/changes/archive/2026-12-29-dashu-workflow-engine-db/design.md 的 4 组 7 张目标表裁决。
-- 2026-12-29 用户裁决：正式空库入口名形态取 Schema 名（workflow_execution／workflow_checkpoint_objects），各模块代码目录 SQL 文件名统一为 schema.sql；跨仓 check_layout.py 与 13 份基线同步清单待责任域落地，本文件不宣称已过 extra 门禁。
-- 正式空库入口按数据库设计规范 V1.1 §1／§5 的 `<库名>.sql` 执行；本文件标「评审稿，非冻结」，不冒充初始化入口、不参与通配执行、不改 SERVICES/check_layout.py/grants/ 登记、不代表结构冻结或责任域联签。
-- 所有环境共用同一套结构口径，不按环境复制、派生或改写 DDL，不设 candidate/、_review/、评审索引或第二份基线 SQL；环境差异只在连接、账号、凭据与 grants/ 授权配置。
-- 只含首版运行库 6 张表（workflow_run、node_execution、node_invocation、run_event、run_checkpoint、run_operation）；W1-J01 尝试级／决定级围栏两张候选表默认关闭，迁移 001–006 的 result_write_digest／RECONCILE_RESULT／result_proof_ref 等增量列不纳入基线。
-- 本文件内全部对象限于 workflow_execution 单库 Schema；受保护检查点正文另库 workflow_checkpoint_objects，无跨库外键、JOIN、共享写账号或分布式事务，域外只存稳定引用。
-- 每个逻辑库独立执行；角色授权由 grants/ 按需配置。仅用于全新空库，不执行历史迁移、不回填、不启用候选。WEDB-G1–WEDB-G3 仍为 GATE_PENDING。

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

CREATE SCHEMA workflow_execution;

SET default_tablespace = '';
SET default_table_access_method = heap;

-- A · 运行父行与租约 ---------------------------------------------------------

CREATE TABLE workflow_execution.workflow_run (
    -- 可信部署环境引用，用于环境隔离与作用域组合键；取值：最多 256 字符，必填，由受信服务上下文给出，不接受请求体自报。
    environment_ref varchar(256) NOT NULL,
    -- 可信租户标识，与环境构成隔离作用域；取值：最多 160 字符，必填，由受信服务上下文给出，不接受请求体自报。
    tenant_id varchar(160) NOT NULL,
    -- 运行稳定标识，一次派发只有一个运行；取值：原生 uuid，必填，由服务端生成，重放返回原值不登记别名。
    run_id uuid NOT NULL,
    -- 根任务稳定引用，任务中心为权威；取值：最多 256 字符，必填，域外事实由权威 API 校验，不在本库展开业务正文。
    task_ref varchar(256) NOT NULL,
    -- 可信派发尝试稳定引用，与根任务构成派发唯一键；取值：最多 256 字符，必填，同尝试换键由业务契约以 409001 拒绝。
    attempt_ref varchar(256) NOT NULL,
    -- 确切工作流定义稳定引用，不读最新草稿；取值：最多 256 字符，必填，域外只存稳定引用。
    workflow_id varchar(256) NOT NULL,
    -- 确切封存版本稳定引用，执行只按原版本绑定；取值：最多 256 字符，必填，版本正文由 Definition 权威持有。
    version_ref varchar(256) NOT NULL,
    -- 规范定义摘要，用于封存与恢复一致性核对；取值：sha256: 加 64 位小写十六进制，共 71 字符，必填，由业务契约校验格式。
    definition_digest varchar(71) NOT NULL,
    -- 依赖清单摘要，与定义摘要构成双摘要且不可互代；取值：sha256: 加 64 位小写十六进制，共 71 字符，必填。
    manifest_digest varchar(71) NOT NULL,
    -- 执行用途，决定发布与调试范围；取值：DEBUG 或 RELEASE，必填，RELEASE 必须有发布引用、DEBUG 禁止该字段，由业务契约与 CHECK 共同校验。
    purpose text NOT NULL,
    -- 运行状态，终态不可恢复；取值：QUEUED／RUNNING／WAITING／CANCELLING／CANCELLED／SUCCEEDED／FAILED／RECOVERY_REQUIRED 之一，必填，迁移由当前状态与纪元作写入条件。
    state text NOT NULL,
    -- 执行纪元，隔离旧执行端；取值：正整数，默认 1，必填，严格递增且不回退，旧纪元不得写入或推进。
    execution_epoch bigint DEFAULT 1 NOT NULL,
    -- 当前持租实例稳定引用；取值：最多 256 字符，可空，与租约截止必须成对出现或同时为空，不以空串代替未知。
    lease_owner_ref varchar(256),
    -- 当前租约截止时点；取值：UTC timestamptz，可空，与持租实例必须成对出现或同时为空，暂停期间不维持无界租约。
    lease_until timestamptz,
    -- 输入快照稳定引用，不是输入正文；取值：最多 512 字符，可空，绑定未确认前不读取封存内容。
    input_ref varchar(512),
    -- 成果结果稳定引用，不是成果正文；取值：最多 512 字符，可空，仅当前成果读权通过时可对外返回。
    output_ref varchar(512),
    -- 运行内事件序号水位，与关键业务状态同事务维护；取值：非负整数，默认 0，必填，单位：序号，按运行单调递增。
    event_seq bigint DEFAULT 0 NOT NULL,
    -- 运行截止时点；取值：UTC timestamptz，可空，截止后不发起新调用、不宣称执行成功，由派发契约校验。
    deadline_at timestamptz,
    -- 异步运行失败码；取值：登记整数错误码，可空，查询仍返回 200，不改 HTTP 状态，由各权威域映射。
    failure_code integer,
    -- 最近检查点稳定引用，另库对象身份；取值：原生 uuid，可空，域外引用无跨库外键，按 checkpoint_id 与权威读权衔接。
    checkpoint_id uuid,
    -- 启动授权稳定引用，不能兑换网关凭据；取值：最多 512 字符，可空，由任务中心发出的受众限定授权给出。
    dispatch_grant_ref varchar(512),
    -- 预算稳定引用，不建第二套额度账本；取值：最多 256 字符，可空，实时准入由权威额度账户与账本决定。
    budget_ref varchar(256),
    -- 发布环境稳定引用，RELEASE 专用；取值：最多 256 字符，可空，purpose 为 RELEASE 时必填、DEBUG 时必须为空。
    release_ref varchar(256),
    -- 记录创建时点，用于稳定排序与游标；取值：UTC timestamptz，默认 now()，必填。
    created_at timestamptz DEFAULT now() NOT NULL,
    -- 有效变更更新时点，列的默认值不负责更新；取值：UTC timestamptz，默认 now()，必填，由写入方随有效变更更新。
    updated_at timestamptz DEFAULT now() NOT NULL,
    -- 首次执行时点；取值：UTC timestamptz，可空， QUEUED 阶段为空，不以伪造日期代替未知。
    started_at timestamptz,
    -- 终态时点；取值：UTC timestamptz，可空，仅终态提交时写入，与状态事件同事务。
    finished_at timestamptz,
    CONSTRAINT pk_workflow_run PRIMARY KEY (run_id),
    CONSTRAINT uk_workflow_run_scope_id UNIQUE (environment_ref, tenant_id, run_id),
    CONSTRAINT uk_workflow_run_dispatch UNIQUE (environment_ref, tenant_id, task_ref, attempt_ref),
    CONSTRAINT ck_workflow_run_purpose CHECK (purpose IN ('DEBUG', 'RELEASE')),
    CONSTRAINT ck_workflow_run_state CHECK (state IN ('QUEUED', 'RUNNING', 'WAITING', 'CANCELLING', 'CANCELLED', 'SUCCEEDED', 'FAILED', 'RECOVERY_REQUIRED')),
    CONSTRAINT ck_workflow_run_release_ref CHECK ((purpose = 'RELEASE' AND release_ref IS NOT NULL) OR (purpose = 'DEBUG' AND release_ref IS NULL)),
    CONSTRAINT ck_workflow_run_epoch CHECK (execution_epoch >= 1),
    CONSTRAINT ck_workflow_run_event_seq CHECK (event_seq >= 0),
    CONSTRAINT ck_workflow_run_definition_digest CHECK (definition_digest ~ '^sha256:[0-9a-f]{64}$'),
    CONSTRAINT ck_workflow_run_manifest_digest CHECK (manifest_digest ~ '^sha256:[0-9a-f]{64}$'),
    CONSTRAINT ck_workflow_run_lease_pair CHECK ((lease_owner_ref IS NULL) = (lease_until IS NULL)),
    CONSTRAINT ck_workflow_run_scope_nonempty CHECK (environment_ref <> '' AND tenant_id <> '' AND task_ref <> '' AND attempt_ref <> '')
);

COMMENT ON TABLE workflow_execution.workflow_run IS '引擎运行域父行：派发唯一、确切版本与双摘要、执行纪元与租约、状态与事件水位；根任务、审批、额度与成果正文不在此复制，清理前核对未决调用与在途任务';

CREATE INDEX idx_workflow_run_scope_state
    ON workflow_execution.workflow_run (environment_ref, tenant_id, state, created_at, run_id);

CREATE INDEX idx_workflow_run_lease
    ON workflow_execution.workflow_run (environment_ref, tenant_id, lease_until)
    WHERE lease_until IS NOT NULL;

-- B · 节点执行与受管调用 -----------------------------------------------------

CREATE TABLE workflow_execution.node_execution (
    -- 可信部署环境引用，用于环境隔离与作用域组合键；取值：最多 256 字符，必填，由受信服务上下文给出。
    environment_ref varchar(256) NOT NULL,
    -- 可信租户标识，与环境构成隔离作用域；取值：最多 160 字符，必填，由受信服务上下文给出。
    tenant_id varchar(160) NOT NULL,
    -- 所属运行稳定引用；取值：原生 uuid，必填，与作用域组合外键防止跨租户误关联。
    run_id uuid NOT NULL,
    -- 节点执行稳定标识，一次尝试一行；取值：原生 uuid，必填，由服务端生成并用于轨迹与证明坐标。
    node_execution_id uuid NOT NULL,
    -- 确切封存图中的节点标识；取值：最多 256 字符，必填，不由画布展示或节点数推导。
    node_id varchar(256) NOT NULL,
    -- 规范化子图／迭代路径键，用于同节点不同迭代的唯一性；取值：最多 512 字符，必填，由服务端按业务契约序列化，不藏授权字段或凭据。
    iteration_path_key varchar(512) NOT NULL,
    -- 节点尝试号，每次尝试独立；取值：正整数，必填，纯计算重试仍按限次策略由业务契约裁决。
    attempt_no integer NOT NULL,
    -- 节点执行状态；取值：PENDING／RUNNING／WAITING／SKIPPED／SUCCEEDED／FAILED／CANCELLED／RECOVERY_REQUIRED 之一，必填，仅 SUCCEEDED 且获权成果可返回非空结果引用。
    state text NOT NULL,
    -- 提交事实的执行纪元；取值：正整数，必填，旧纪元迟到提交由条件写拒绝。
    execution_epoch bigint NOT NULL,
    -- 节点输入稳定引用，不是输入正文；取值：最多 512 字符，可空，调度器只解析当前节点声明绑定的输入。
    input_ref varchar(512),
    -- 节点输出稳定引用，不是成果正文；取值：最多 512 字符，可空，仅 SUCCEEDED 且已有获权成果时可返回。
    output_ref varchar(512),
    -- 选中出口稳定键，用于从已提交事实重建边状态与汇合；取值：最多 256 字符，可空，不另建逐边状态镜像。
    selected_exit_key varchar(256),
    -- 节点失败码；取值：登记整数错误码，可空，由各权威域映射，不把 API 状态当业务正文。
    failure_code integer,
    -- 记录创建时点；取值：UTC timestamptz，默认 now()，必填。
    created_at timestamptz DEFAULT now() NOT NULL,
    -- 有效变更更新时点；取值：UTC timestamptz，默认 now()，必填，由写入方随有效变更更新。
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT pk_node_execution PRIMARY KEY (node_execution_id),
    CONSTRAINT uk_node_execution_scope_id UNIQUE (environment_ref, tenant_id, run_id, node_execution_id),
    CONSTRAINT uk_node_execution_attempt UNIQUE (environment_ref, tenant_id, run_id, iteration_path_key, node_id, attempt_no),
    CONSTRAINT fk_node_execution_run FOREIGN KEY (environment_ref, tenant_id, run_id)
        REFERENCES workflow_execution.workflow_run (environment_ref, tenant_id, run_id),
    CONSTRAINT ck_node_execution_state CHECK (state IN ('PENDING', 'RUNNING', 'WAITING', 'SKIPPED', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'RECOVERY_REQUIRED')),
    CONSTRAINT ck_node_execution_attempt_no CHECK (attempt_no >= 1),
    CONSTRAINT ck_node_execution_epoch CHECK (execution_epoch >= 1),
    CONSTRAINT ck_node_execution_path_key CHECK (iteration_path_key <> ''),
    CONSTRAINT ck_node_execution_succeeded_result CHECK (state <> 'SUCCEEDED' OR output_ref IS NOT NULL OR failure_code IS NULL)
);

COMMENT ON TABLE workflow_execution.node_execution IS '节点运行事实：一次尝试一行，每个成功节点独立提交；边状态、就绪集、变量索引与作用域结果索引由已提交事实重建，派生索引丢失不影响正确性';

CREATE INDEX idx_node_execution_run_state
    ON workflow_execution.node_execution (environment_ref, tenant_id, run_id, state, created_at);

CREATE TABLE workflow_execution.node_invocation (
    -- 可信部署环境引用，用于环境隔离与作用域组合键；取值：最多 256 字符，必填，由受信服务上下文给出。
    environment_ref varchar(256) NOT NULL,
    -- 可信租户标识，与环境构成隔离作用域；取值：最多 160 字符，必填，由受信服务上下文给出。
    tenant_id varchar(160) NOT NULL,
    -- 所属运行稳定引用；取值：原生 uuid，必填，与作用域及节点执行稳定引用共同构成 4 列组合外键，防止跨租户与跨运行误关联。
    run_id uuid NOT NULL,
    -- 所属节点执行稳定引用；取值：原生 uuid，必填，同节点可多次调用，每次物理调用一行；与 run_id 同序命中 uk_node_execution_scope_id。
    node_execution_id uuid NOT NULL,
    -- 物理调用稳定标识，发送围栏的唯一坐标；取值：最多 256 字符，必填，未知结果按原调用键查证不换键重发。
    call_id varchar(256) NOT NULL,
    -- 原调用意图的幂等键；取值：最多 256 字符，必填，同键同参返回原回执、同键异参由业务契约以 409002 拒绝。
    idempotency_key varchar(256) NOT NULL,
    -- 规范化请求摘要，绑定路径、目标、输入、版本与纪元条件；取值：sha256: 加 64 位小写十六进制，共 71 字符，必填，不含可刷新认证头或追踪头。
    request_digest varchar(71) NOT NULL,
    -- 固定资源稳定引用；取值：最多 512 字符，必填，域外事实由资源权威 API 校验，不接受任意 URL。
    resource_ref varchar(512) NOT NULL,
    -- 确切资源版本；取值：最多 256 字符，必填，不使用浮动最新版本。
    resource_version varchar(256) NOT NULL,
    -- 获准动作；取值：最多 128 字符，必填，资源版本与动作通过封存依赖清单及当前治理授权解析。
    action varchar(128) NOT NULL,
    -- 调用事实状态，与对账事实视图五档对齐；取值：PENDING／COMMITTED／REJECTED／NOT_EXECUTED／UNKNOWN 之一，必填，已授予未确认的发送资格视为可能在途。
    state text NOT NULL,
    -- 可信回执稳定引用；取值：最多 512 字符，可空，未查清不得标为取消成功或普通失败。
    receipt_ref varchar(512),
    -- 适用预算占位稳定引用；取值：最多 256 字符，可空，不建第二套计量账本，未知结果不释放或重复计费。
    budget_ref varchar(256),
    -- 发送期限；取值：UTC timestamptz，可空，取消、撤权、接管与发送资格授予串行裁决。
    send_deadline_at timestamptz,
    -- 提交事实的执行纪元；取值：正整数，必填，旧纪元不得获得新发送资格或提交推进。
    execution_epoch bigint NOT NULL,
    -- 记录创建时点，用于运行围栏内原子登记；取值：UTC timestamptz，默认 now()，必填。
    created_at timestamptz DEFAULT now() NOT NULL,
    -- 有效变更更新时点；取值：UTC timestamptz，默认 now()，必填，由写入方随有效变更更新。
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT pk_node_invocation PRIMARY KEY (environment_ref, tenant_id, call_id),
    CONSTRAINT uk_node_invocation_idempotency UNIQUE (environment_ref, tenant_id, idempotency_key),
    CONSTRAINT fk_node_invocation_node FOREIGN KEY (environment_ref, tenant_id, run_id, node_execution_id)
        REFERENCES workflow_execution.node_execution (environment_ref, tenant_id, run_id, node_execution_id),
    CONSTRAINT ck_node_invocation_state CHECK (state IN ('PENDING', 'COMMITTED', 'REJECTED', 'NOT_EXECUTED', 'UNKNOWN')),
    CONSTRAINT ck_node_invocation_request_digest CHECK (request_digest ~ '^sha256:[0-9a-f]{64}$'),
    CONSTRAINT ck_node_invocation_epoch CHECK (execution_epoch >= 1),
    CONSTRAINT ck_node_invocation_target CHECK (resource_ref <> '' AND resource_version <> '' AND action <> '')
);

COMMENT ON TABLE workflow_execution.node_invocation IS '受管外部调用的发送围栏事实：原调用意图、请求摘要、资源版本与期限同事务登记，事务外发送；不保存计量账本、上游原始报文或凭据，未知结果保留待核对';

CREATE INDEX idx_node_invocation_node
    ON workflow_execution.node_invocation (environment_ref, tenant_id, run_id, node_execution_id, state);

CREATE INDEX idx_node_invocation_run
    ON workflow_execution.node_invocation (environment_ref, tenant_id, run_id, state);

-- C · 事件、检查点身份与命令回执 ---------------------------------------------

CREATE TABLE workflow_execution.run_event (
    -- 可信部署环境引用，用于环境隔离与作用域组合键；取值：最多 256 字符，必填，由受信服务上下文给出。
    environment_ref varchar(256) NOT NULL,
    -- 可信租户标识，与环境构成隔离作用域；取值：最多 160 字符，必填，由受信服务上下文给出。
    tenant_id varchar(160) NOT NULL,
    -- 所属运行稳定引用；取值：原生 uuid，必填，与作用域及关联节点共同构成 4 列节点组合外键，运行级由 fk_run_event_run 闭合。
    run_id uuid NOT NULL,
    -- 运行内单调事件序号，支持有序游标重放；取值：正整数，必填，单位：序号，与关键业务状态同事务提交，消费端按 run_id 与序号去重。
    sequence bigint NOT NULL,
    -- 关联节点执行稳定引用；取值：原生 uuid，可空，仅节点级事件填写，无记录不填零值；空值在默认 MATCH SIMPLE 下不触发节点组合外键。
    node_execution_id uuid,
    -- 事件类型；取值：RUN_STATE／NODE_STATE／CHECKPOINT／RESULT_AVAILABLE 之一，必填，首批四类不自造新类型。
    event_type text NOT NULL,
    -- 与类型对应的状态值；取值：最多 64 字符，可空，仅状态类型填写，由业务契约校验取值域。
    state text,
    -- 事件失败码；取值：登记整数错误码，可空，由各权威域映射。
    failure_code integer,
    -- 成果可用事件的证据稳定引用；取值：最多 512 字符，可空，event_type 为 RESULT_AVAILABLE 时必填且须当前成果授权。
    evidence_ref varchar(512),
    -- 限量的元数据／引用扩展，不藏业务唯一键、授权字段或凭据；取值：jsonb 对象，可空，序列化后不超过 65536 字节，有版本边界由业务契约校验。
    payload jsonb,
    -- 提交事实的执行纪元；取值：正整数，必填，旧纪元不得写入或推进。
    execution_epoch bigint NOT NULL,
    -- 事件业务发生时点；取值：UTC timestamptz，必填，与记录时点区分，不伪造日期。
    occurred_at timestamptz NOT NULL,
    -- 事件落库时点；取值：UTC timestamptz，默认 now()，必填，用于增量查询与水位对账。
    recorded_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT pk_run_event PRIMARY KEY (environment_ref, tenant_id, run_id, sequence),
    CONSTRAINT fk_run_event_run FOREIGN KEY (environment_ref, tenant_id, run_id)
        REFERENCES workflow_execution.workflow_run (environment_ref, tenant_id, run_id),
    CONSTRAINT fk_run_event_node FOREIGN KEY (environment_ref, tenant_id, run_id, node_execution_id)
        REFERENCES workflow_execution.node_execution (environment_ref, tenant_id, run_id, node_execution_id),
    CONSTRAINT ck_run_event_sequence CHECK (sequence >= 1),
    CONSTRAINT ck_run_event_type CHECK (event_type IN ('RUN_STATE', 'NODE_STATE', 'CHECKPOINT', 'RESULT_AVAILABLE')),
    CONSTRAINT ck_run_event_result_evidence CHECK (event_type <> 'RESULT_AVAILABLE' OR evidence_ref IS NOT NULL),
    CONSTRAINT ck_run_event_epoch CHECK (execution_epoch >= 1),
    CONSTRAINT ck_run_event_payload_type CHECK (payload IS NULL OR jsonb_typeof(payload) = 'object'),
    CONSTRAINT ck_run_event_payload_size CHECK (payload IS NULL OR octet_length(payload::text) <= 65536)
);

COMMENT ON TABLE workflow_execution.run_event IS '运行有序事件与游标重放事实：与关键业务状态同事务提交，无输入全文、凭据或上游报文；断线按游标读回，事件不替代授权，不能由 SSE 拼状态';

CREATE INDEX idx_run_event_node
    ON workflow_execution.run_event (environment_ref, tenant_id, run_id, node_execution_id);

CREATE TABLE workflow_execution.run_checkpoint (
    -- 可信部署环境引用，用于环境隔离与作用域组合键；取值：最多 256 字符，必填，由受信服务上下文给出。
    environment_ref varchar(256) NOT NULL,
    -- 可信租户标识，与环境构成隔离作用域；取值：最多 160 字符，必填，由受信服务上下文给出。
    tenant_id varchar(160) NOT NULL,
    -- 所属运行稳定引用；取值：原生 uuid，必填，与作用域组合外键防止跨租户误关联。
    run_id uuid NOT NULL,
    -- 检查点稳定标识，另库对象仓按同一 ID 对齐；取值：原生 uuid，必填，无跨库外键，孤立对象不具备恢复资格。
    checkpoint_id uuid NOT NULL,
    -- 运行内检查点序号；取值：正整数，必填，单位：序号，同运行唯一且覆盖已提交进度。
    sequence bigint NOT NULL,
    -- 确切定义摘要，恢复时核对兼容性；取值：sha256: 加 64 位小写十六进制，共 71 字符，必填。
    definition_digest varchar(71) NOT NULL,
    -- 不透明内核状态引用，指向受保护对象仓；取值：最多 512 字符，必填，正文不在本库，对象先写元数据后提交。
    engine_state_ref varchar(512) NOT NULL,
    -- 内核状态格式版本，不兼容快照不得恢复；取值：最多 64 字符，必填，由引擎契约校验兼容性。
    engine_schema_version varchar(64) NOT NULL,
    -- 保存快照时的执行纪元；取值：正整数，必填，旧纪元不得写入或推进。
    execution_epoch bigint NOT NULL,
    -- 检查点创建时点；取值：UTC timestamptz，默认 now()，必填，不以较早快照回滚已确认事实。
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT pk_run_checkpoint PRIMARY KEY (environment_ref, tenant_id, checkpoint_id),
    CONSTRAINT uk_run_checkpoint_sequence UNIQUE (environment_ref, tenant_id, run_id, sequence),
    CONSTRAINT fk_run_checkpoint_run FOREIGN KEY (environment_ref, tenant_id, run_id)
        REFERENCES workflow_execution.workflow_run (environment_ref, tenant_id, run_id),
    CONSTRAINT ck_run_checkpoint_sequence CHECK (sequence >= 1),
    CONSTRAINT ck_run_checkpoint_epoch CHECK (execution_epoch >= 1),
    CONSTRAINT ck_run_checkpoint_definition_digest CHECK (definition_digest ~ '^sha256:[0-9a-f]{64}$'),
    CONSTRAINT ck_run_checkpoint_schema_version CHECK (engine_schema_version <> '')
);

COMMENT ON TABLE workflow_execution.run_checkpoint IS '运行库只保存检查点身份、摘要、格式版本与序号；受保护状态正文另库保存，过期、未获准或不兼容快照不能恢复，接管只读原纪元有效检查点及后续事实';

CREATE INDEX idx_run_checkpoint_run
    ON workflow_execution.run_checkpoint (environment_ref, tenant_id, run_id, sequence, execution_epoch);

CREATE TABLE workflow_execution.run_operation (
    -- 可信部署环境引用，用于环境隔离与作用域组合键；取值：最多 256 字符，必填，由受信服务上下文给出。
    environment_ref varchar(256) NOT NULL,
    -- 可信租户标识，与环境构成隔离作用域；取值：最多 160 字符，必填，由受信服务上下文给出。
    tenant_id varchar(160) NOT NULL,
    -- 引擎自有命令操作稳定标识；取值：原生 uuid，必填，与任务中心根任务 ID 不混用。
    operation_id uuid NOT NULL,
    -- 已绑定运行稳定引用；取值：原生 uuid，可空，未绑定命令不猜测 run_id，不以空串或零值代替未知。
    run_id uuid,
    -- 命令种类；取值：START／CANCEL／RESUME 之一，必填，恢复不是发起新运行。
    kind text NOT NULL,
    -- 稳定服务调用方引用，构成幂等键域；取值：最多 256 字符，必填，由验真后的工作负载身份给出。
    caller_ref varchar(256) NOT NULL,
    -- 原幂等键，由任务中心为同一次动作生成并保留；取值：最多 256 字符，必填，重放先鉴权再查原键。
    idempotency_key varchar(256) NOT NULL,
    -- 规范化请求摘要，绑定路径、目标、输入、版本与纪元条件；取值：sha256: 加 64 位小写十六进制，共 71 字符，必填。
    request_digest varchar(71) NOT NULL,
    -- 命令回执状态；取值：ACCEPTED 或 NOOP，必填，只表示已持久受理或无需再次执行，不代表运行终态。
    status text NOT NULL,
    -- 原响应 HTTP 状态，供同键同参重放；取值：100–599 整数，必填，临时 503 不缓存为永久幂等结果。
    http_status integer NOT NULL,
    -- 原治理决定稳定引用；取值：最多 512 字符，可空，恢复决定在租户／环境内只消费一次，与消费时点必须成对出现或同时为空。
    decision_ref varchar(512),
    -- 决定一次性消费时点；取值：UTC timestamptz，可空，重放不得再次消费决定。
    decision_consumed_at timestamptz,
    -- 预期执行纪元；取值：正整数，可空，命令查证时按原纪元比对，错纪元由业务契约拒绝。
    execution_epoch bigint,
    -- 脱敏审计意图，与状态、摘要、回执同事务写入；取值：文本，可空，审计结果仍归审计域，不含凭据或敏感全文。
    audit_intent text,
    -- 技术追踪引用；取值：最多 256 字符，可空，业务审计与技术 Trace 分离。
    trace_ref varchar(256),
    -- 记录创建时点；取值：UTC timestamptz，默认 now()，必填。
    created_at timestamptz DEFAULT now() NOT NULL,
    -- 有效变更更新时点；取值：UTC timestamptz，默认 now()，必填，由写入方随有效变更更新。
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT pk_run_operation PRIMARY KEY (environment_ref, tenant_id, operation_id),
    CONSTRAINT uk_run_operation_idempotency UNIQUE (environment_ref, tenant_id, caller_ref, kind, idempotency_key),
    CONSTRAINT fk_run_operation_run FOREIGN KEY (environment_ref, tenant_id, run_id)
        REFERENCES workflow_execution.workflow_run (environment_ref, tenant_id, run_id),
    CONSTRAINT ck_run_operation_kind CHECK (kind IN ('START', 'CANCEL', 'RESUME')),
    CONSTRAINT ck_run_operation_status CHECK (status IN ('ACCEPTED', 'NOOP')),
    CONSTRAINT ck_run_operation_http_status CHECK (http_status BETWEEN 100 AND 599),
    CONSTRAINT ck_run_operation_request_digest CHECK (request_digest ~ '^sha256:[0-9a-f]{64}$'),
    CONSTRAINT ck_run_operation_decision_pair CHECK ((decision_ref IS NULL) = (decision_consumed_at IS NULL)),
    CONSTRAINT ck_run_operation_epoch CHECK (execution_epoch IS NULL OR execution_epoch >= 1)
);

COMMENT ON TABLE workflow_execution.run_operation IS '引擎命令回执与一次性恢复决定消费：同键同参返原回执、异参冲突、未知按原键查证；不是任务中心根任务受理表，清理前核对未决意图与保留窗口';

CREATE UNIQUE INDEX uk_run_operation_decision
    ON workflow_execution.run_operation (environment_ref, tenant_id, decision_ref)
    WHERE decision_ref IS NOT NULL;

CREATE INDEX idx_run_operation_scope_created
    ON workflow_execution.run_operation (environment_ref, tenant_id, kind, created_at, operation_id);

CREATE INDEX idx_run_operation_run
    ON workflow_execution.run_operation (environment_ref, tenant_id, run_id);
