package workflowengine

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"dashu-ai/workflow-engine/internal/application"
	"dashu-ai/workflow-engine/internal/infrastructure/identityhttp"
)

type workflowMCPGatewayFunc func(context.Context, application.MCPBinding, identityhttp.Credential,
	json.RawMessage) (application.MCPReceipt, error)

func (f workflowMCPGatewayFunc) InvokeReadOnly(ctx context.Context, b application.MCPBinding,
	c identityhttp.Credential, raw json.RawMessage,
) (application.MCPReceipt, error) {
	return f(ctx, b, c, raw)
}

func identityMCPBinding(t *testing.T) application.MCPBinding {
	t.Helper()
	return application.MCPBinding{Owner: ExecutionOwner{RunCoordinate: RunCoordinate{Epoch: 1,
		RunID: "11111111-1111-4111-8111-111111111111"}}, TaskID: "task", AttemptID: "attempt",
		VersionID:       "22222222-2222-4222-8222-222222222222",
		NodeExecutionID: "33333333-3333-4333-8333-333333333333",
		Deadline:        time.Now().Add(time.Minute),
		Intent: InvocationIntent{InvocationID: "original-invocation",
			IdempotencyKey: "original-invocation", AuthorizationRef: "node-auth",
			ResourceVersionRef: "resource-v1",
			Action:             "read", ToolRef: "query", RequestDigest: digest(t, `{"id":1}`)}}
}

// identityStageFixture 模拟实际线规，不替代 Identity 的持久签发或真实网关授权。
func identityStageFixture(t *testing.T, b application.MCPBinding, phase string, calls *atomic.Int32,
) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		path, key, token := "/internal/v1/identity/runtime-delegations",
			"original-invocation-issue", "issue-fixture"
		if phase == "exchange" {
			path, key, token = "/internal/v1/identity/gateway-token-exchanges",
				"original-invocation-exchange", "exchange-fixture"
		}
		if r.Method != http.MethodPost || r.URL.Path != path || r.Header.Get("Idempotency-Key") != key ||
			r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("阶段、原键或服务身份错配")
			w.WriteHeader(400)
			return
		}
		intent := identityIntent(b)
		var in map[string]json.RawMessage
		if json.NewDecoder(r.Body).Decode(&in) != nil || string(in["execution_subject"]) != `"WORKFLOW"` {
			t.Error("错误的节点身份协议")
			w.WriteHeader(400)
			return
		}
		var binding identityhttp.Binding
		var target identityhttp.Target
		if json.Unmarshal(in["binding"], &binding) != nil || json.Unmarshal(in["target"], &target) != nil ||
			binding != intent.Binding || target != intent.Target {
			t.Error("原调用坐标错配")
			w.WriteHeader(400)
			return
		}
		data := map[string]any{"binding": binding, "target": target, "audience": "gateway"}
		if phase == "issue" {
			data["execution_subject"] = "WORKFLOW"
			data["delegation_ref"], data["policy_revision"] = "delegate", "rev1"
			data["expires_at"] = time.Now().Add(20 * time.Second)
		} else {
			if string(in["delegation_ref"]) != `"delegate"` || string(in["mode"]) != `"EXCHANGE"` {
				t.Error("未绑定原委托")
			}
			data["credential_id"] = "cred"
			data["access_token"], data["token_type"] = "fixture-gateway-token", "Bearer"
			data["expires_at"] = time.Now().Add(10 * time.Second)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": data})
	}
}

func TestWorkflowMCPIdentityComposition(t *testing.T) {
	for _, tc := range []struct {
		name, token string
		ok          bool
	}{
		{"独立阶段完成后只允许单次发送", "exchange-fixture", true},
		{"阶段令牌不能复用", "issue-fixture", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := identityMCPBinding(t)
			var iss, exc atomic.Int32
			var sends int
			cfg := WorkflowMCPAuthorityConfig{
				IssuePeer:    workflowTestPeer(t, 201, identityStageFixture(t, b, "issue", &iss)),
				ExchangePeer: workflowTestPeer(t, 202, identityStageFixture(t, b, "exchange", &exc)),
				Audience:     "gateway",
				Resolve: func(context.Context, Dispatch, application.MCPBinding) (
					application.MCPResolution, error) {
					return application.MCPResolution{}, ErrPermission
				},
				IssueToken: func(context.Context, application.MCPBinding) (string, error) {
					return "issue-fixture", nil
				},
				ExchangeToken: func(context.Context, application.MCPBinding) (string, error) {
					return tc.token, nil
				},
				Gateway: workflowMCPGatewayFunc(func(_ context.Context, got application.MCPBinding,
					c identityhttp.Credential, raw json.RawMessage,
				) (application.MCPReceipt, error) {
					sends++
					if got != b || c.DelegationRef != "delegate" ||
						c.AccessToken() != "fixture-gateway-token" ||
						!matches(raw, b.Intent.RequestDigest) {
						t.Error("网关收到的原绑定或凭据不匹配")
					}
					return application.MCPReceipt{Binding: got}, nil
				}),
			}
			a, err := NewWorkflowMCPAuthority(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer a.CloseIdleConnections()
			sender, err := a.Authorize(context.Background(), b)
			if !tc.ok {
				if !errors.Is(err, ErrPermission) || sender != nil ||
					iss.Load() != 1 || exc.Load() != 0 {
					t.Fatalf("阶段拒绝错误：%v", err)
				}
				return
			}
			if err != nil || iss.Load() != 1 || exc.Load() != 1 || sends != 0 {
				t.Fatalf("签发兑换失败或提前发送：%v", err)
			}
			raw := json.RawMessage(`{"id":1}`)
			if _, err := sender.Invoke(context.Background(), b, raw); err != nil {
				t.Fatal(err)
			}
			if _, err := sender.Invoke(context.Background(), b, raw); !errors.Is(err, ErrUnknown) {
				t.Fatalf("重复发送未拒绝：%v", err)
			}
			if sends != 1 {
				t.Fatalf("发送次数错误：%d", sends)
			}
		})
	}
}
