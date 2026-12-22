// Package domain 定义工作流执行域的固定快照与确定性运行规则，不依赖传输、授权或存储。
package domain

import (
	"encoding/json"
	"errors"
)

// 归类由领域规则决定，调用方可以用 errors.Is 区分拒绝原因。
var (
	ErrDefinition = errors.New("流程定义无效或暂不支持")
	ErrSnapshot   = errors.New("版本或输入快照不匹配")
	ErrInput      = errors.New("运行输入不符合定义")
)

// Binding 同时锁定版本标识、定义摘要和依赖摘要。授权不属于该值对象。
type Binding struct {
	WorkflowID       string
	VersionID        string
	DefinitionDigest string
	ManifestDigest   string
}

// Version 是定义域提供的不可变执行快照，编辑器布局不参与执行。
type Version struct {
	WorkflowID string
	VersionID  string
	Purpose    string
	Definition json.RawMessage
	Manifest   json.RawMessage
}

// ResourceRef 固定资源三元组；编译时禁止解析动态版本。
type ResourceRef struct {
	ResourceID string `json:"resource_id"`
	Version    string `json:"version"`
	Action     string `json:"action"`
}

// Dependency 是封存时声明的接口及可选制品版本证据，不是当前授权。
type Dependency struct {
	ResourceRef
	InterfaceDigest string `json:"interface_digest"`
	ArtifactDigest  string `json:"artifact_digest,omitempty"`
}
