package httpwire

import (
	"encoding/json"
	"net/http"
)

// WriteEnvelope 序列化固定响应信封。错误码和消息必须由调用方先映射到公开契约。
// 业务数据为空时仍输出 data:null，且不会对已提交的响应头尝试第二次写入。
func WriteEnvelope(w http.ResponseWriter, status, code int, message string, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Data    any    `json:"data"`
	}{code, message, data})
}
