package application

import (
	"encoding/json"

	"dashu-ai/workflow-engine/internal/domain"
)

// LocalCheckpointSchema 标识本地根图续跑格式。版本改变时需为已存对象提供兼容读路径。
const LocalCheckpointSchema = "local-dag-v1"

// LocalCheckpoint 固定正文的字段顺序与名称，供规范摘要和既有对象读回使用。
// Run 绑定原执行纪元；Binding 和 InputRef 还需与运行库记录逐项匹配。
type LocalCheckpoint struct {
	Schema   string        `json:"schema"`
	ID       string        `json:"id"`
	Run      RunCoordinate `json:"run"`
	Binding  Binding       `json:"binding"`
	InputRef string        `json:"input_ref"`
	Progress LocalProgress `json:"progress"`
}

// EncodeLocalCheckpoint 在编码前估算变量展开体积，防止共享引用放大内存开销。
// 摘要使用规范 JSON；不改变对象仓保存的原始字节，也不取代数据库事务的绑定校验。
func EncodeLocalCheckpoint(body LocalCheckpoint) (json.RawMessage, string, error) {
	pool := make(map[string]any, len(body.Progress.Pool))
	for id, values := range body.Progress.Pool {
		pool[id] = values
	}
	if !domain.FitsPayload(pool) {
		return nil, "", ErrInput
	}
	raw, err := json.Marshal(body)
	if err != nil || len(raw) > domain.MaxJSON {
		return nil, "", ErrInput
	}
	digest, err := domain.CanonicalDigest(raw)
	return raw, digest, err
}

// DecodeLocalCheckpoint 检查格式、原坐标和最小进度结构，拒绝作为检查点保存的任意 JSON。
// 对象仓使用此检查验证正文类型；恢复方还须校验内容摘要、双摘要、输入及已执行前缀。
// 空但非 nil 的映射是有效状态，例如根图尚未选择任何条件边时的 Reached。
func DecodeLocalCheckpoint(raw json.RawMessage, run RunCoordinate, id string) (LocalCheckpoint, error) {
	// 先限长再解码，避免对象写口在加密和入库前分配超限正文。
	if len(raw) > domain.MaxJSON {
		return LocalCheckpoint{}, ErrSnapshot
	}
	var body LocalCheckpoint
	if domain.DecodeJSON(raw, &body) != nil || body.Schema != LocalCheckpointSchema || body.ID != id ||
		body.Run != run || body.Progress.Next <= 0 ||
		body.Progress.Pool == nil || body.Progress.Reached == nil {
		return LocalCheckpoint{}, ErrSnapshot
	}
	return body, nil
}
