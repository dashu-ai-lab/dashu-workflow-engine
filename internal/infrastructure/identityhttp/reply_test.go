package identityhttp

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func asObject(t *testing.T, value any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(value)
	var obj map[string]any
	if err != nil || json.Unmarshal(raw, &obj) != nil {
		t.Fatal("测试对象构造失败")
	}
	return obj
}

func invokeStage(c *Client, in Intent, exchange bool) error {
	if exchange {
		out, err := c.Exchange(context.Background(), sampleExchange(in), exchangeToken)
		if err != nil && out != (Credential{}) {
			return errors.New("拒绝时返回了部分兑换回执")
		}
		return err
	}
	out, err := c.Issue(context.Background(), sampleIssue(in), issueToken)
	if err != nil && out != (Delegation{}) {
		return errors.New("拒绝时返回了部分签发回执")
	}
	return err
}

func stageReceipt(t *testing.T, in Intent, exchange bool) map[string]any {
	t.Helper()
	if exchange {
		return asObject(t, sampleCredential(in))
	}
	return asObject(t, sampleDelegation(in))
}

func TestStageReplyBinding(t *testing.T) {
	pki := makePKI(t)
	for _, exchange := range []bool{false, true} {
		name := "签发"
		if exchange {
			name = "兑换"
		}
		for _, tc := range []struct{ group, field string }{
			{"binding", "task_id"}, {"binding", "attempt_id"}, {"binding", "run_id"},
			{"binding", "node_execution_id"}, {"binding", "execution_epoch"}, {"binding", "version_id"},
			{"binding", "invocation_id"}, {"target", "kind"}, {"target", "resource_version_ref"},
			{"target", "action"}, {"target", "tool_ref"},
		} {
			t.Run(name+"/"+tc.field, func(t *testing.T) {
				in := sampleIntent()
				receipt := stageReceipt(t, in, exchange)
				receipt[tc.group].(map[string]any)[tc.field] = "other"
				s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) {
					reply(w, 200, 0, receipt)
				})
				c := testClient(t, s.URL, pki)
				if err := invokeStage(c, in, exchange); !errors.Is(err, ErrUnavailable) {
					t.Fatalf("错绑回包未关闭：%v", err)
				}
			})
		}
	}
}

func TestStageReplyFields(t *testing.T) {
	pki := makePKI(t)
	for _, tc := range []struct {
		name, field string
		value       any
		stage       string
		remove      bool
	}{
		{"错受众", "audience", "other", "both", false},
		{"过期", "expires_at", time.Now().Add(-time.Second), "both", false},
		{"超过上限", "expires_at", time.Now().Add(time.Minute), "both", false},
		{"缺期限", "expires_at", nil, "both", true},
		{"空坐标", "binding", nil, "both", false},
		{"空目标", "target", nil, "both", false},
		{"错主体", "execution_subject", "WORKER", "issue", false},
		{"缺委托引用", "delegation_ref", nil, "issue", true},
		{"无策略", "policy_revision", "", "issue", false},
		{"签发混入凭据", "access_token", gatewayToken, "issue", false},
		{"未知回显", "delegation_ref", "other", "exchange", false},
		{"缺凭据 ID", "credential_id", nil, "exchange", true},
		{"错令牌类型", "token_type", "bearer", "exchange", false},
		{"空令牌", "access_token", "", "exchange", false},
		{"非法令牌", "access_token", "token,token", "exchange", false},
		{"超长令牌", "access_token", strings.Repeat("a", 513), "exchange", false},
	} {
		for _, exchange := range []bool{false, true} {
			stage := "issue"
			if exchange {
				stage = "exchange"
			}
			if tc.stage != "both" && tc.stage != stage {
				continue
			}
			t.Run(stage+"/"+tc.name, func(t *testing.T) {
				in := sampleIntent()
				receipt := stageReceipt(t, in, exchange)
				if tc.remove {
					delete(receipt, tc.field)
				} else {
					receipt[tc.field] = tc.value
				}
				s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) {
					reply(w, 200, 0, receipt)
				})
				err := invokeStage(testClient(t, s.URL, pki), in, exchange)
				if !errors.Is(err, ErrUnavailable) {
					t.Fatalf("异常回包未关闭：%v", err)
				}
			})
		}
	}
}

func TestReplyExpiryBounds(t *testing.T) {
	pki := makePKI(t)
	for _, tc := range []struct {
		name     string
		exchange bool
		expires  func(Intent) time.Time
	}{
		{"签发超过本地期限", false, func(in Intent) time.Time { return in.Deadline.Add(time.Second) }},
		{"兑换超过原委托期限", true, func(in Intent) time.Time { return in.Deadline.Add(-time.Second) }},
		{"签发超过 30 秒", false, func(Intent) time.Time { return time.Now().Add(31 * time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := sampleIntent()
			if tc.name == "签发超过 30 秒" {
				in.Deadline = time.Now().Add(time.Minute)
			}
			data := stageReceipt(t, in, tc.exchange)
			data["expires_at"] = tc.expires(in)
			s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) {
				reply(w, 200, 0, data)
			})
			err := invokeStage(testClient(t, s.URL, pki), in, tc.exchange)
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("超出期限的回包未关闭：%v", err)
			}
		})
	}
}

func TestStrictReplyShape(t *testing.T) {
	pki := makePKI(t)
	for _, tc := range []struct {
		name string
		edit func(string) string
	}{
		{"重复状态码", func(s string) string { return strings.Replace(s, `"code":0`, `"code":0,"code":0`, 1) }},
		{"大小写别名", func(s string) string { return strings.Replace(s, `"code":0`, `"Code":0`, 1) }},
		{"空状态码", func(s string) string { return strings.Replace(s, `"code":0`, `"code":null`, 1) }},
		{"未知信封字段", func(s string) string { return `{"unknown":1,` + s[1:] }},
		{"重复回执字段", func(s string) string {
			return strings.Replace(s, `"audience":`, `"audience":"x","audience":`, 1)
		}},
		{"重复坐标", func(s string) string {
			return strings.Replace(s, `"task_id":`, `"task_id":"x","task_id":`, 1)
		}},
		{"坐标大小写", func(s string) string { return strings.Replace(s, `"task_id":`, `"Task_id":`, 1) }},
		{"坐标额外字段", func(s string) string {
			return strings.Replace(s, `"task_id":`, `"claim_id":"x","task_id":`, 1)
		}},
		{"目标额外字段", func(s string) string {
			return strings.Replace(s, `"kind":`, `"model":"x","kind":`, 1)
		}},
		{"数值纪元", func(s string) string {
			return strings.Replace(s, `"9223372036854775807"`, `9223372036854775807`, 1)
		}},
		{"尾随 JSON", func(s string) string { return s + ` {}` }},
		{"非法 UTF-8", func(s string) string { return s + "\xff" }},
		{"超长正文", func(s string) string { return s + strings.Repeat(" ", maxBody) }},
	} {
		for _, exchange := range []bool{false, true} {
			stage := "issue"
			if exchange {
				stage = "exchange"
			}
			t.Run(stage+"/"+tc.name, func(t *testing.T) {
				in := sampleIntent()
				data := stageReceipt(t, in, exchange)
				raw, _ := json.Marshal(map[string]any{"code": 0, "message": "success", "data": data})
				s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("Cache-Control", "no-store")
					_, _ = w.Write([]byte(tc.edit(string(raw))))
				})
				err := invokeStage(testClient(t, s.URL, pki), in, exchange)
				if !errors.Is(err, ErrUnavailable) {
					t.Fatalf("非法 JSON 回包未关闭：%v", err)
				}
			})
		}
	}
}

func TestReplyStatusAndHeader(t *testing.T) {
	pki := makePKI(t)
	for _, tc := range []struct {
		name           string
		status, code   int
		content, cache string
		data           any
		want           error
	}{
		{"拒绝", 403, 403001, "application/json", "no-store", nil, ErrDenied},
		{"待绑定或过期", 409, 409001, "application/json", "no-store", nil, ErrNotCurrent},
		{"原键冲突", 409, 409002, "application/json", "no-store", nil, ErrConflict},
		{"请求错误", 400, 400001, "application/json", "no-store", nil, ErrInput},
		{"未知冲突", 409, 409999, "application/json", "no-store", nil, ErrUnavailable},
		{"权威不可用", 503, 503002, "application/json", "no-store", nil, ErrUnavailable},
		{"状态码冲突", 403, 409001, "application/json", "no-store", nil, ErrUnavailable},
		{"失败含数据", 403, 403001, "application/json", "no-store", map[string]any{}, ErrUnavailable},
		{"非 JSON", 403, 403001, "text/plain", "no-store", nil, ErrUnavailable},
		{"允许缓存", 403, 403001, "application/json", "public", nil, ErrUnavailable},
		{"缺缓存头", 403, 403001, "application/json", "", nil, ErrUnavailable},
		{"HTTP 200 假失败", 200, 409001, "application/json", "no-store", nil, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.content)
				if tc.cache != "" {
					w.Header().Set("Cache-Control", tc.cache)
				}
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": tc.code, "data": tc.data, "message": gatewayToken,
				})
			})
			c := testClient(t, s.URL, pki)
			for _, exchange := range []bool{false, true} {
				err := invokeStage(c, sampleIntent(), exchange)
				if !errors.Is(err, tc.want) || strings.Contains(err.Error(), gatewayToken) {
					t.Fatal("响应状态分类错误或原始诊断泄露")
				}
			}
		})
	}
}
