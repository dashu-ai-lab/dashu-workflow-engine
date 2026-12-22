package workflowengine

import (
	"context"

	"kaiwu-ai/workflow-engine/internal/application"
	"kaiwu-ai/workflow-engine/internal/infrastructure/postgres"
)

// NodeProofRequest 对应受信治理侧的事实查证，不是通用节点查询。
type NodeProofRequest = application.NodeProofRequest

// NodeProof 返回与请求逐项匹配的时点证据；它不是最终的物理发送许可。
type NodeProof = application.NodeProof

// PersistentNodeProofs 使用运行主库，不使用可能滞后于撤权事实的读副本。
type PersistentNodeProofs struct{ reader postgres.NodeProofReader }

// NewPersistentNodeProofs 不从全局变量获取数据库连接或凭据。
func NewPersistentNodeProofs(db LeaseDatabase) (*PersistentNodeProofs, error) {
	if db == nil {
		return nil, ErrPermission
	}
	return &PersistentNodeProofs{reader: postgres.NodeProofReader{DB: db}}, nil
}

// Verify 校验坐标后读取节点证据，不在读路径签发访问凭据。
func (r *PersistentNodeProofs) Verify(ctx context.Context, req NodeProofRequest) (NodeProof, error) {
	if !validNodeProof(req) {
		return NodeProof{}, ErrInput
	}
	return r.reader.Verify(ctx, req)
}

// 申请、兑换和网关核验所需坐标必须完整，不接受任意资源 URL、秘密或缺失的绑定。
func validNodeProof(req NodeProofRequest) bool {
	if !validRunCoordinate(req.RunCoordinate) || !validUUID(req.VersionID) || !validUUID(req.NodeExecutionID) ||
		req.ToolRef != "" && !isRef(req.ToolRef) {
		return false
	}
	if req.Phase != "ISSUE" && req.Phase != "EXCHANGE" && req.Phase != "VERIFY" {
		return false
	}
	for _, field := range []string{req.TaskID, req.AttemptID, req.InvocationID, req.AuthorizationRef,
		req.ResourceVersionRef, req.Action} {
		if !isRef(field) {
			return false
		}
	}
	return true
}
