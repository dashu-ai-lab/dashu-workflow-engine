package httpapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"

	"dashu-ai/workflow-engine/internal/domain"
	"slices"
	"strings"
	"time"
)

// 游标签名绑定主体、作用域、对象、筛选和可见性；只存位置，不存租户名称、授权或结果引用。
// 每次读仍需独立认证与对象授权；这个签名只是防篡改，不能兑换服务凭据。
type cursorDomain struct {
	CallerRef string
	Tenant    string
	Env       string
	View      HTTPVisibility
	Kind      string
	Object    string
	Filter    string
}

type cursorPosition struct {
	Sequence int64      `json:"s,omitempty"`
	Created  *time.Time `json:"t,omitempty"`
	ID       string     `json:"id,omitempty"`
}

func pageDomain(p WorkloadPrincipal, v HTTPVisibility, kind, id, filter string) cursorDomain {
	// 只绑定本集合会使用的可见性，避免无关权限改变迫使读游标作废。
	if kind == "events" {
		v.NodeResults, v.Capabilities = false, nil
	} else if kind == "nodes" {
		v.Result, v.Checkpoint, v.Capabilities = false, false, nil
	} else {
		v.Result, v.Checkpoint, v.NodeResults = false, false, false
		v.Capabilities = slices.Clone(v.Capabilities)
		slices.Sort(v.Capabilities)
	}
	return cursorDomain{CallerRef: p.CallerRef, Tenant: p.TenantID, Env: p.EnvironmentRef,
		View: v, Kind: kind, Object: id, Filter: filter}
}

func (a *Handler) encodeCursor(d cursorDomain, p cursorPosition) (string, error) {
	if !isRef(d.View.ViewRef) {
		return "", ErrAuthorityUnavailable
	}
	body, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	part := base64.RawURLEncoding.EncodeToString(body)
	return part + "." + base64.RawURLEncoding.EncodeToString(a.cursorMAC(d, part)), nil
}

func (a *Handler) decodeCursor(d cursorDomain, token string) (cursorPosition, error) {
	if !isRef(d.View.ViewRef) {
		return cursorPosition{}, ErrAuthorityUnavailable
	}
	if token == "" {
		return cursorPosition{}, nil
	}
	if len(token) > 384 {
		return cursorPosition{}, ErrConflict
	}
	part, sign, ok := strings.Cut(token, ".")
	sig, err := base64.RawURLEncoding.Strict().DecodeString(sign)
	if !ok || err != nil || !hmac.Equal(sig, a.cursorMAC(d, part)) {
		return cursorPosition{}, ErrConflict
	}
	body, err := base64.RawURLEncoding.Strict().DecodeString(part)
	var p cursorPosition
	if err != nil || domain.DecodeJSON(body, &p) != nil || p.Sequence < 0 {
		return cursorPosition{}, ErrConflict
	}
	return p, nil
}

func (a *Handler) cursorMAC(d cursorDomain, part string) []byte {
	scope, _ := json.Marshal(d) // 域只含字符串和布尔值，编码无动态类型。
	m := hmac.New(sha256.New, a.cursorKey)
	_, _ = m.Write([]byte("dashu-workflow-cursor-v1\n"))
	_, _ = m.Write(scope)
	_, _ = m.Write([]byte("\n" + part))
	return m.Sum(nil)
}
