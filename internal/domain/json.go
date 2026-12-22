package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"strings"
)

const maxJSON = 1 << 20

// CanonicalDigest 使用本验证版的稳定 JSON 表示，保留数字词法，不宣称跨语言签约。
func CanonicalDigest(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || len(raw) > maxJSON {
		return "", ErrDefinition
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := scanJSON(d, 0); err != nil {
		return "", err
	}
	if _, err := d.Token(); err != io.EOF {
		return "", ErrDefinition
	}
	var value any
	if err := decodeJSON(raw, &value); err != nil {
		return "", err
	}
	return marshalDigest(value)
}

// scanJSON 在结构体解码前拒绝重复键与过深嵌套，避免不同解析路径看到不同含义。
func scanJSON(d *json.Decoder, depth int) error {
	if depth > 64 {
		return ErrDefinition
	}
	token, err := d.Token()
	if err != nil {
		return ErrDefinition
	}
	sep, delimited := token.(json.Delim)
	if !delimited {
		return nil
	}
	keys := map[string]bool{}
	for d.More() {
		if sep == '{' {
			key, err := d.Token()
			name, ok := key.(string)
			// Go 结构体解码会折叠大小写；提前拒绝此类碰撞，不能让后者静默覆盖前者。
			name = strings.ToLower(name)
			if err != nil || !ok || keys[name] {
				return ErrDefinition
			}
			keys[name] = true
		}
		if err := scanJSON(d, depth+1); err != nil {
			return err
		}
	}
	if _, err := d.Token(); err != nil {
		return ErrDefinition
	}
	return nil
}

// encodePayload 在序列化前估算展开大小。同一个上游对象被多次引用时，
// 即使变量池很小，最终 JSON 也可能被放大，因此不能只检查序列化后的长度。
func encodePayload(value any) (json.RawMessage, error) {
	budget := maxJSON
	if !withinPayload(value, &budget) {
		return nil, ErrInput
	}
	raw, err := json.Marshal(value)
	if err != nil || len(raw) > maxJSON {
		return nil, ErrInput
	}
	return raw, nil
}

// withinPayload 按字符串最坏转义长度保守扣减；限制展开体积，不改变内容或类型。
func withinPayload(value any, budget *int) bool {
	*budget -= 4
	if *budget < 0 {
		return false
	}
	switch v := value.(type) {
	case string:
		*budget -= len(v) * 6
	case json.Number:
		*budget -= len(v)
	case []any:
		for _, item := range v {
			if !withinPayload(item, budget) {
				return false
			}
		}
	case map[string]any:
		for key, item := range v {
			*budget -= len(key)*6 + 4
			if !withinPayload(item, budget) {
				return false
			}
		}
	}
	return *budget >= 0
}

// decodeJSON 保留数字精度和未知字段拒绝行为，错误只暴露分类而不带原输入。
func decodeJSON(raw json.RawMessage, value any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	d.DisallowUnknownFields()
	if err := d.Decode(value); err != nil {
		return ErrDefinition
	}
	if d.Decode(new(any)) != io.EOF {
		return ErrDefinition
	}
	return nil
}

func marshalDigest(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func isDigest(value string) bool {
	s := strings.TrimPrefix(value, "sha256:")
	if len(value) != 71 || len(s) != 64 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func isRef(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for _, c := range value {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			strings.ContainsRune("_.:-", c)) {
			return false
		}
	}
	return true
}
