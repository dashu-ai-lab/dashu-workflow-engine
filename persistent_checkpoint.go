package workflowengine

import (
	"context"
	"encoding/json"

	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/infrastructure/postgres"
)

// CheckpointObjects 保存不可变的受管引擎状态，必须按坐标与检查点 ID 隔离和鉴权。
// 写入必须幂等且不可覆盖其他内容。未提交元数据的对象不能作为恢复凭据，由对象端另行对账回收。
// 对象内容可含变量正文；实现不得记录或公开正文，不得把 ref 当作访问许可。
type CheckpointObjects interface {
	PutCheckpoint(context.Context, RunCoordinate, string, json.RawMessage) (string, error)
	ReadCheckpoint(context.Context, RunCoordinate, string, string) (json.RawMessage, error)
}

// LocalPausePolicy 仅用于受信的本地根图边界。它不充当治理审批，不解释任意 DSL 为暂停命令。
// 策略在一个节点已落库之后调用；结束节点不触发暂停，未选中的节点也不触发。
type LocalPausePolicy interface {
	PauseAfter(context.Context, RunCoordinate, string) (bool, error)
}

// checkpointRecord 不包含状态正文；正文只有用该绑定从对象端读回并校验后才能消费。
type checkpointRecord = application.CheckedCheckpoint

// localProgress 是下一节点游标及已完成前缀的状态；数字按原 JSON 词法保存。
// 游标指向首个未处理节点，恢复只读其后的后缀，不重新计算已决分支和变量。
type localProgress = application.LocalProgress

// PersistentCheckpoints 处理同运行快照与对象之间的绑定校验，不提供公开正文读取路由。
type PersistentCheckpoints struct {
	db      SchedulerDatabase
	objects CheckpointObjects
	store   postgres.ExecutionStore
}

// NewPersistentCheckpoints 要求主库与受控对象端口，拒绝本地路径、任意 URL 和明文日志回退。
func NewPersistentCheckpoints(db SchedulerDatabase, objects CheckpointObjects) (*PersistentCheckpoints, error) {
	if db == nil || objects == nil {
		return nil, ErrPermission
	}
	return &PersistentCheckpoints{db: db, objects: objects, store: postgres.ExecutionStore{DB: db}}, nil
}

// pause 先暂存不可变对象，再在活动租约下原子写入检查点和 WAITING；对象写成功不等于暂停成功。
// 本地根图不允许有外部调用或成果写入。已经取消、失租或截止时不登记可供恢复的快照。
func (p *PersistentCheckpoints) pause(
	ctx context.Context, owner ExecutionOwner, d Dispatch, progress localProgress,
) error {
	id, err := newID()
	if err != nil {
		return err
	}
	body := application.LocalCheckpoint{Schema: application.LocalCheckpointSchema, ID: id, Run: owner.RunCoordinate,
		Binding: d.Binding, InputRef: d.InputRef, Progress: progress}
	raw, digest, err := application.EncodeLocalCheckpoint(body)
	if err != nil {
		return err
	}
	ref, err := p.objects.PutCheckpoint(ctx, owner.RunCoordinate, id, raw)
	if err != nil || !isRef(ref) {
		return ErrSnapshot
	}
	if !validExecutionOwner(owner) {
		return ErrInput
	}
	return p.store.PauseCheckpoint(ctx, owner, d, id, ref, digest, body.Schema, progress.Next)
}

// load 校验确切坐标、架构版本、双摘要及输入绑定。不接收用户自行指定的对象位置。
func (p *PersistentCheckpoints) load(ctx context.Context, record checkpointRecord) (localProgress, error) {
	if record.Schema != application.LocalCheckpointSchema || !isRef(record.Ref) || !isDigest(record.Digest) {
		return localProgress{}, ErrSnapshot
	}
	raw, err := p.objects.ReadCheckpoint(ctx, record.Run, record.ID, record.Ref)
	if err != nil || !matches(raw, record.Digest) {
		return localProgress{}, ErrSnapshot
	}
	body, err := application.DecodeLocalCheckpoint(raw, record.Run, record.ID)
	if err != nil || body.Binding != record.Binding || body.InputRef != record.InputRef {
		return localProgress{}, ErrSnapshot
	}
	return body.Progress, nil
}
