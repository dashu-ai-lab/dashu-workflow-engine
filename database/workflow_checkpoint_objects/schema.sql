-- 大树工作流引擎检查点对象仓空库基线（评审稿，非冻结）：逻辑库 workflow-checkpoints / 库名与 Schema workflow_checkpoint_objects。
-- 文件名统一为 schema.sql；代码目录按库名 workflow_checkpoint_objects/ 隔离，正式空库入口为 database/dashu-workflow-engine/workflow-checkpoints/workflow_checkpoint_objects.sql。
-- 依据：大树总体技术方案 V3.5 §11、大树工作流引擎技术方案-正式版-V1.0 §5.6.2/§7.4、数据库设计规范 V1.1 §1/§6，以及 openspec/changes/archive/2026-12-29-dashu-workflow-engine-db/design.md 的第 D 组目标表裁决。
-- 2026-12-29 用户裁决：正式空库入口名形态取 Schema 名（workflow_execution／workflow_checkpoint_objects），各模块代码目录 SQL 文件名统一为 schema.sql；跨仓 check_layout.py 与 13 份基线同步清单待责任域落地，本文件不宣称已过 extra 门禁。
-- 正式空库入口按数据库设计规范 V1.1 §1／§5 的 `<库名>.sql` 执行；本文件标「评审稿，非冻结」，不冒充初始化入口、不参与通配执行、不改 SERVICES/check_layout.py/grants/ 登记、不代表结构冻结或责任域联签。
-- 所有环境共用同一套结构口径，不按环境复制、派生或改写 DDL，不设 candidate/、_review/、评审索引或第二份基线 SQL；环境差异只在连接、账号、凭据与 grants/ 授权配置。
-- 只含首版 1 张表 checkpoint_object；运行元数据仍在 workflow_execution 库，本仓不是对外成果仓，不保存密钥正文、成果正文或凭据。
-- 本文件内全部对象限于 workflow_checkpoint_objects 单库 Schema；与运行库按稳定 checkpoint_id 对齐，无跨库外键、JOIN、共享写账号或分布式事务。
-- 专用对象角色只读追加、运行元数据角色不可直接读取对象表；对象先写、元数据后提交，孤立对象不具备恢复资格。WEDB-G1–WEDB-G3 仍为 GATE_PENDING。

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

CREATE SCHEMA workflow_checkpoint_objects;

SET default_tablespace = '';
SET default_table_access_method = heap;

-- D · 受保护检查点对象仓 -----------------------------------------------------

CREATE TABLE workflow_checkpoint_objects.checkpoint_object (
    -- 可信部署环境引用，用于环境隔离与作用域组合键；取值：最多 256 字符，必填，由受信服务上下文给出，不接受请求体自报。
    environment_ref varchar(256) NOT NULL,
    -- 可信租户标识，与环境构成隔离作用域；取值：最多 160 字符，必填，由受信服务上下文给出。
    tenant_id varchar(160) NOT NULL,
    -- 检查点稳定标识，与运行库 run_checkpoint 按同一 ID 对齐；取值：原生 uuid，必填，无跨库外键，孤立对象不具备恢复资格。
    checkpoint_id uuid NOT NULL,
    -- 所属运行稳定引用，用于认证域绑定与恢复坐标核对；取值：原生 uuid，必填，域外事实不展开为业务正文。
    run_id uuid NOT NULL,
    -- 保存快照时的原执行纪元，认证域绑定完整坐标；取值：正整数，必填，旧纪元不得写入或推进。
    execution_epoch bigint NOT NULL,
    -- 密钥版本引用，不是密钥正文；取值：最多 256 字符，必填，密钥由受控配置注入，不在数据库或日志保存，由引擎加密契约校验版本存在；与 nonce 构成全局唯一，密钥域签认归 WEDB-Q4。
    key_ref varchar(256) NOT NULL,
    -- AES-256-GCM 随机 nonce；取值：bytea，固定 12 字节，必填，每次写入重新生成，与 key_ref 构成全局唯一约束兜底，不复用。
    nonce bytea NOT NULL,
    -- AES-256-GCM 认证密文，状态正文上限 1 MiB；取值：bytea，1–1048576 字节，必填，认证域绑定完整坐标与密钥版本，不存明文状态。
    ciphertext bytea NOT NULL,
    -- 对象创建时点；取值：UTC timestamptz，默认 now()，必填，对象先写、元数据后提交，追加事实不设 updated_at。
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT pk_checkpoint_object PRIMARY KEY (environment_ref, tenant_id, checkpoint_id),
    CONSTRAINT uk_checkpoint_object_nonce UNIQUE (key_ref, nonce),
    CONSTRAINT ck_checkpoint_object_epoch CHECK (execution_epoch >= 1),
    CONSTRAINT ck_checkpoint_object_key_ref CHECK (key_ref <> ''),
    CONSTRAINT ck_checkpoint_object_nonce CHECK (octet_length(nonce) = 12),
    CONSTRAINT ck_checkpoint_object_ciphertext_size CHECK (octet_length(ciphertext) BETWEEN 1 AND 1048576),
    CONSTRAINT ck_checkpoint_object_scope_nonempty CHECK (environment_ref <> '' AND tenant_id <> '')
);

COMMENT ON TABLE workflow_checkpoint_objects.checkpoint_object IS '引擎独立受保护检查点对象仓：只保存检查点坐标、密钥版本引用、随机 nonce 与 AES-256-GCM 认证密文；运行元数据仍在 workflow_execution 库，本仓不对外提供成果，孤立对象不具备恢复资格';

CREATE INDEX idx_checkpoint_object_run
    ON workflow_checkpoint_objects.checkpoint_object (environment_ref, tenant_id, run_id, execution_epoch);
