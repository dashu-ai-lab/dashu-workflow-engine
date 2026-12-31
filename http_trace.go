package workflowengine

import (
	"context"

	"dashu-ai/workflow-engine/internal/adapter/httpwire"
)

// RequestMetadata 保留真实权威与对象适配器的公开追踪契约，不提供授权上下文。
type RequestMetadata = httpwire.RequestMetadata

// MetadataFromContext 按宿主原入口读取经过协议层规范化的追踪字段。
func MetadataFromContext(ctx context.Context) (RequestMetadata, bool) {
	return httpwire.MetadataFromContext(ctx)
}
