-- 由迁移身份执行，object_role 必须是独立非所有者角色，不继承运行或迁移角色。
-- 对象端口仅追加与读取，清理不得使用此身份。连接和密钥由部署方分别提供。
BEGIN;
GRANT USAGE ON SCHEMA workflow_checkpoint_objects TO :"object_role";
GRANT SELECT, INSERT ON workflow_checkpoint_objects.checkpoint_object TO :"object_role";
COMMIT;
