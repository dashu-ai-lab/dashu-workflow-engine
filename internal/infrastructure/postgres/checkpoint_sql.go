package postgres

import (
	"context"

	"dashu-ai/workflow-engine/internal/application"
)

// CiphertextStore 只能访问独立对象仓，存入的字节必须由调用方完成认证加密。
// 不接触明文、密钥或运行主库事务；追加冲突由上层读回原对象核对内容。
type CiphertextStore struct{ DB RowQuerier }

// CheckReady 不读取对象或写入探针记录，仅检查查询和追加权限。
func (s CiphertextStore) CheckReady(ctx context.Context) (bool, error) {
	const query = `SELECT count(ciphertext),has_table_privilege(current_user,
    'workflow_checkpoint_objects.checkpoint_object','INSERT')
FROM workflow_checkpoint_objects.checkpoint_object WHERE false`
	var count int64
	var canInsert bool
	err := s.DB.QueryRow(ctx, query).Scan(&count, &canInsert)
	return canInsert, err
}

// Insert 不覆盖已提交密文；冲突返回原驱动无行错误供上层识别。
func (s CiphertextStore) Insert(ctx context.Context, run application.RunCoordinate,
	id, key string, nonce, sealed []byte,
) (string, error) {
	const query = `INSERT INTO workflow_checkpoint_objects.checkpoint_object
    (checkpoint_id,tenant_id,environment_ref,run_id,execution_epoch,key_ref,nonce,ciphertext)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (checkpoint_id) DO NOTHING RETURNING checkpoint_id::text`
	var saved string
	err := s.DB.QueryRow(ctx, query, id, run.TenantID, run.EnvironmentRef, run.RunID,
		run.Epoch, key, nonce, sealed).Scan(&saved)
	return saved, err
}

// Read 按原作用域和纪元读回密文，认证标签和编码由加密对象适配器校验。
func (s CiphertextStore) Read(ctx context.Context, run application.RunCoordinate, id string,
) (string, []byte, []byte, error) {
	const query = `SELECT key_ref,nonce,ciphertext FROM workflow_checkpoint_objects.checkpoint_object
WHERE checkpoint_id=$1 AND tenant_id=$2 AND environment_ref=$3 AND run_id=$4 AND execution_epoch=$5`
	var key string
	var nonce, sealed []byte
	err := s.DB.QueryRow(ctx, query, id, run.TenantID, run.EnvironmentRef, run.RunID,
		run.Epoch).Scan(&key, &nonce, &sealed)
	return key, nonce, sealed, err
}

// PauseCheckpoint 只接收已经保存到对象仓的检查点引用及其摘要。
// 主库拒绝暂停时，该对象不能作为恢复凭据；锁内再次核验原快照、租约及截止时刻。
func (s ExecutionStore) PauseCheckpoint(ctx context.Context, owner application.ExecutionOwner,
	d application.Dispatch, id, ref, digest, schema string, next int,
) error {
	_, err := s.write(ctx, owner, pauseCheckpointSQL, id, ref, digest, schema,
		d.Binding.DefinitionDigest, d.Binding.ManifestDigest, d.InputRef, next)
	return err
}

// 当前活动租约持有父行锁后，验证已落库的本地前缀与双摘要及输入绑定。
// 检查点序号取 CHECKPOINT 事件水位；该事件、WAITING 与清租约是同一提交。
const pauseCheckpointSQL = activeExecutionSQL + `
ready AS MATERIALIZED (
    SELECT a.* FROM active a
    WHERE a.definition_digest=$10 AND a.manifest_digest=$11 AND a.input_snapshot_ref=$12
      AND NOT a.result_write_started AND a.result_ref IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM workflow_execution.node_invocation i
          WHERE i.tenant_id=a.tenant_id AND i.environment_ref=a.environment_ref AND i.run_id=a.run_id
      ) AND EXISTS (
          SELECT 1 FROM workflow_execution.node_execution n
          WHERE n.tenant_id=a.tenant_id AND n.environment_ref=a.environment_ref AND n.run_id=a.run_id
          HAVING count(*)=$13 AND count(DISTINCT n.node_id)=$13 AND bool_and(n.state IN ('SUCCEEDED','SKIPPED'))
      )
), saved AS (
    INSERT INTO workflow_execution.run_checkpoint (
        checkpoint_id,tenant_id,environment_ref,run_id,checkpoint_seq,execution_epoch,definition_digest,
        engine_state_ref,engine_state_digest,engine_schema_version
    )
    SELECT $6,tenant_id,environment_ref,run_id,event_seq+1,execution_epoch,definition_digest,$7,$8,$9 FROM ready
    RETURNING checkpoint_id,run_id
), stopped AS (
    UPDATE workflow_execution.workflow_run r
    SET state='WAITING',lease_owner_ref=NULL,lease_until=NULL,event_seq=r.event_seq+2,
        updated_at=greatest(r.updated_at,a.checked_at)
    FROM ready a JOIN saved s USING (run_id) WHERE r.run_id=a.run_id
    RETURNING r.*,a.checked_at,s.checkpoint_id
), events AS (
    INSERT INTO workflow_execution.run_event (
        tenant_id,environment_ref,run_id,event_seq,execution_epoch,kind,state,evidence_ref,occurred_at
    )
    SELECT tenant_id,environment_ref,run_id,event_seq-1,execution_epoch,'CHECKPOINT',NULL,
           checkpoint_id::text,checked_at FROM stopped
    UNION ALL
    SELECT tenant_id,environment_ref,run_id,event_seq,execution_epoch,'RUN_STATE',state,NULL,checked_at FROM stopped
    RETURNING run_id,event_seq
)
SELECT s.checkpoint_id::text FROM stopped s JOIN events e ON e.run_id=s.run_id AND e.event_seq=s.event_seq`
