// Package httpwire 实现引擎内部 HTTP 协议，不持有业务用例、授权权威或数据库连接。
package httpwire

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"

	"dashu-ai/workflow-engine/internal/domain"
)

var (
	// ErrQuery 表示查询无法按该端点的单值字段契约解析。
	ErrQuery = errors.New("查询参数无效")
	// ErrContent 表示写入正文不符合媒体类型、大小或字段约束。
	ErrContent = errors.New("请求正文无效")
	// ErrRequired 表示契约要求的字段或请求头缺失，而非其值不合法。
	ErrRequired = errors.New("缺少必填字段或请求头")
)

// BodyJSON 只接受一个 application/json 正文；先限长和验证字段，再解码到传输 DTO。
// 在调用业务授权或落库前拒绝重复键、显式 null、额外 JSON 值和未知字段。
func BodyJSON(w http.ResponseWriter, r *http.Request, out any) error {
	h := r.Header.Values("Content-Type")
	if len(h) == 0 {
		return ErrRequired
	}
	if len(h) != 1 {
		return ErrContent
	}
	kind, _, err := mime.ParseMediaType(h[0])
	if err != nil || kind != "application/json" {
		return ErrContent
	}
	defer r.Body.Close()
	raw, err := readBody(w, r, out)
	if err != nil {
		return err
	}
	if domain.DecodeJSON(raw, out) != nil {
		return ErrContent
	}
	return nil
}

// readBody 核对 JSON 标签的精确拼写，防止 Go 标准解码的大小写折叠扩大输入范围。
// 当前写接口均使用平坦结构体；空的可选引用必须用省略字段表示。
func readBody(w http.ResponseWriter, r *http.Request, dest any) (json.RawMessage, error) {
	const capBytes = 32 << 10
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, capBytes))
	if err != nil || len(raw) == 0 {
		return nil, ErrContent
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if domain.ScanJSON(d) != nil {
		return nil, ErrContent
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return nil, ErrContent
	}
	known := make(map[string]bool)
	t := reflect.TypeOf(dest)
	if t == nil || t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Struct {
		return nil, ErrContent
	}
	t = t.Elem()
	for i := range t.NumField() {
		name, option, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		known[name] = option == "omitempty"
	}
	for k, v := range fields {
		optional, ok := known[k]
		trimmed := bytes.TrimSpace(v)
		if !ok || bytes.Equal(trimmed, []byte("null")) || optional && bytes.Equal(trimmed, []byte(`""`)) {
			return nil, ErrContent
		}
	}
	// 缺字段和值无效属于不同错误；保留未知字段和显式 null 的格式错误优先级。
	for name, optional := range known {
		if _, present := fields[name]; !optional && !present {
			return nil, ErrRequired
		}
	}
	return raw, nil
}

// Query 拒绝 URL 解码错误、未列明的键、重复值与空值，不使用可能静默丢弃错误的 URL.Query。
func Query(r *http.Request, allowed ...string) (url.Values, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, ErrQuery
	}
	for k, v := range q {
		found := false
		for _, field := range allowed {
			found = found || field == k
		}
		if !found || len(v) != 1 || v[0] == "" {
			return nil, ErrQuery
		}
	}
	return q, nil
}

// Page 只解析分页参数，不读取游标内容或建立对象授权。
// 限制使用十进制规范文本；保留默认 50 条及最多 100 条的接口契约。
func Page(r *http.Request, filter string) (limit int, cursor, value string, err error) {
	fields := []string{"limit", "cursor"}
	if filter != "" {
		fields = append(fields, filter)
	}
	q, err := Query(r, fields...)
	if err != nil {
		return 0, "", "", err
	}
	limit = 50
	if raw := q.Get("limit"); raw != "" {
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 100 || strconv.Itoa(limit) != raw {
			return 0, "", "", ErrQuery
		}
	}
	v := q.Get(filter)
	if v != "" && !domain.IsRef(v) {
		return 0, "", "", ErrQuery
	}
	return limit, q.Get("cursor"), v, nil
}

// Bearer 仅提取单个长度受限的凭据。真伪、受众和对象权限必须由在线权威另行核验。
func Bearer(r *http.Request) (string, bool) {
	h := r.Header.Values("Authorization")
	if len(h) != 1 || len(h[0]) > 8192 {
		return "", false
	}
	scheme, token, ok := strings.Cut(h[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return "", false
	}
	for _, c := range token {
		if c <= 32 || c >= 127 || c == ',' {
			return "", false
		}
	}
	return token, true
}
