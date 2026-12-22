package domain

import "encoding/json"

// MaxJSON 是既有执行快照及局部状态的字节上限，不代替传输层请求限制。
const MaxJSON = maxJSON

// ScanJSON 检查单个 JSON 值的结构与字段重复，不接管读取器的 EOF 检查。
func ScanJSON(d *json.Decoder) error { return scanJSON(d, 0) }

// DecodeJSON 以严格字段和精确数字规则解码执行协议数据。
func DecodeJSON(raw json.RawMessage, value any) error { return decodeJSON(raw, value) }

// FitsPayload 检查检查点中的变量池能否在既有展开预算内编码。
func FitsPayload(value any) bool {
	budget := maxJSON
	return withinPayload(value, &budget)
}

// EncodePayload 在编码前限制变量展开体积，避免无界中间结果。
func EncodePayload(value any) (json.RawMessage, error) { return encodePayload(value) }

// MarshalDigest 延用命令及快照中既有的 JSON 摘要编码。
func MarshalDigest(value any) (string, error) { return marshalDigest(value) }

// MatchesDigest 拒绝损坏的 JSON，且不把失败正文带出解码边界。
func MatchesDigest(raw json.RawMessage, want string) bool { return matches(raw, want) }

// IsDigest 判断引用是否符合已有摘要格式，不查询任何远端服务。
func IsDigest(value string) bool { return isDigest(value) }

// IsRef 仅校验引用语法；通过不表示对象存在或已授权。
func IsRef(value string) bool { return isRef(value) }
