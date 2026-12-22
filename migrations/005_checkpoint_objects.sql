-- 引擎内部小型检查点对象仓；不存成果、身份授权或明文状态。
-- 独立 schema 与运行元数据使用不同连接权限，不跨域引用业务表。
BEGIN;
CREATE SCHEMA workflow_checkpoint_objects;
REVOKE ALL ON SCHEMA workflow_checkpoint_objects FROM PUBLIC;
CREATE TABLE workflow_checkpoint_objects.checkpoint_object (
    checkpoint_id uuid PRIMARY KEY,
    tenant_id text NOT NULL CHECK (tenant_id ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    environment_ref text NOT NULL CHECK (environment_ref ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    run_id uuid NOT NULL,
    execution_epoch bigint NOT NULL CHECK (execution_epoch > 0),
    key_ref text NOT NULL CHECK (key_ref ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    nonce bytea NOT NULL CHECK (octet_length(nonce) = 12),
    ciphertext bytea NOT NULL CHECK (octet_length(ciphertext) BETWEEN 17 AND 1048592),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
COMMENT ON SCHEMA workflow_checkpoint_objects IS '引擎小型检查点受保护对象仓，与运行元数据角色分离';
COMMENT ON TABLE workflow_checkpoint_objects.checkpoint_object IS '不可变 AES-256-GCM 加密状态对象；非成果仓';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.checkpoint_id IS '全局唯一检查点标识';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.tenant_id IS '可信租户作用域';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.environment_ref IS '可信环境作用域';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.run_id IS '原运行标识';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.execution_epoch IS '原执行纪元';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.key_ref IS '密钥配置版本引用，不含密钥';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.nonce IS '随机 GCM nonce，认证域绑定完整坐标';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.ciphertext IS '密文及 GCM 认证标签，原文上限 1 MiB';
COMMENT ON COLUMN workflow_checkpoint_objects.checkpoint_object.created_at IS '数据库记录对象创建时间，供后续留存核对';
COMMIT;
