package application_test

import (
	"context"
	"errors"
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/application"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

// newEngine 用测试内的窄端口构造引擎，生产装配不走此路径。
func newEngine(t *testing.T, store *fakeStore, authority *fakeAuthority) *application.Engine {
	t.Helper()
	engine, err := application.NewEngine(store, authority, fakeGates{}, &fakeClock{now: 10}, "instance-a")
	if err != nil {
		t.Fatalf("构造引擎失败: %v", err)
	}
	return engine
}

func startSpec(key string) application.RunSpec {
	return application.RunSpec{RunID: "run-1", TaskID: "task-1", AttemptID: "attempt-1",
		Seal: validSeal(), InputSnapshotRef: "input-ref", DispatchGrantRef: "grant-ref",
		DeadlineAt: "2026-12-31T00:00:00Z", BudgetRef: "budget-ref", IdempotencyKey: key,
		Tenant: "tenant", Environment: "env", Caller: "svc"}
}

func TestStartIdempotency(t *testing.T) {
	cases := []struct {
		name     string
		prepare  func(*fakeStore, *fakeAuthority)
		spec     application.RunSpec
		wantCode int
		replay   bool
	}{
		{"首次受理", func(*fakeStore, *fakeAuthority) {}, startSpec("key-a"), specconst.CodeOK, false},
		{"同键同参重放", func(*fakeStore, *fakeAuthority) {}, startSpec("key-a"), specconst.CodeOK, true},
		{"缺幂等键", func(*fakeStore, *fakeAuthority) {}, func() application.RunSpec {
			spec := startSpec("key-a")
			spec.IdempotencyKey = ""
			return spec
		}(), specconst.CodeBadRequest, false},
		{"缺稳定作用域", func(*fakeStore, *fakeAuthority) {}, func() application.RunSpec {
			spec := startSpec("key-a")
			spec.Caller = ""
			return spec
		}(), specconst.CodeBadRequest, false},
		{"绑定权威不可用失败关闭", func(_ *fakeStore, a *fakeAuthority) {
			a.bindErr = errors.New("timeout")
		}, startSpec("key-a"), specconst.CodeAuthorityUnavailable, false},
		{"权威不可用失败关闭", func(_ *fakeStore, a *fakeAuthority) {
			a.sealErr = errors.New("timeout")
		}, startSpec("key-a"), specconst.CodeAuthorityUnavailable, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
			tc.prepare(store, authority)
			engine := newEngine(t, store, authority)
			var first application.CommandReceipt
			if tc.replay {
				var err error
				first, err = engine.Start(context.Background(), tc.spec)
				if err != nil {
					t.Fatalf("首次受理失败: %v", err)
				}
			}
			receipt, err := engine.Start(context.Background(), tc.spec)
			if tc.wantCode == specconst.CodeOK {
				if tc.replay && (receipt.OperationID != first.OperationID || len(store.runs) != 1) {
					t.Fatalf("重放产生第二个运行或不同回执")
				}
				if err != nil || receipt.OperationID == "" || receipt.Digest == "" {
					t.Fatalf("期望受理回执，得到 %v %+v", err, receipt)
				}
				return
			}
			assertCode(t, err, tc.wantCode)
		})
	}
}

func TestStartDigestAndAttemptConflicts(t *testing.T) {
	t.Run("同键异参", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		engine := newEngine(t, store, authority)
		if _, err := engine.Start(context.Background(), startSpec("key-a")); err != nil {
			t.Fatalf("首次受理失败: %v", err)
		}
		other := startSpec("key-a")
		other.TaskID = "task-2"
		assertCode(t, secondError(engine.Start(context.Background(), other)), specconst.CodeIdempotencyMismatch)
	})
	t.Run("未绑定不读封存内容", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal(),
			bindErr: errors.New("not bound")}
		assertCode(t, secondError(newEngine(t, store, authority).Start(context.Background(), startSpec("key-a"))),
			specconst.CodeAuthorityUnavailable)
		if authority.bindCalls != 1 || authority.definitionCalls != 0 || len(store.runs) != 0 {
			t.Fatal("未绑定时不得读取封存内容、不得调度或写入运行事实")
		}
	})
	t.Run("确切版本摘要不符", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		authority.seal.VersionID = "v2"
		assertCode(t, secondError(newEngine(t, store, authority).Start(context.Background(), startSpec("key-a"))),
			specconst.CodePrecondition)
	})
	t.Run("同尝试换键", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		store.attempts["task-1/attempt-1"] = application.CommandReceipt{Key: "key-a"}
		assertCode(t, secondError(newEngine(t, store, authority).Start(context.Background(), startSpec("key-b"))),
			specconst.CodeConflict)
	})
}

func TestCancelResumeAndReads(t *testing.T) {
	t.Run("取消 NOOP 记录回执", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateCancelling, Epoch: 1}
		engine := newEngine(t, store, authority)
		receipt, err := engine.Cancel(context.Background(), "run-1", "key-c", "1", 1)
		if err != nil || !receipt.NOOP {
			t.Fatalf("期望 NOOP 回执，得到 %v %+v", err, receipt)
		}
		replay, err := engine.Cancel(context.Background(), "run-1", "key-c", "1", 1)
		if err != nil || replay.OperationID != receipt.OperationID || !replay.NOOP {
			t.Fatalf("同键同参应返原 NOOP 回执，得到 %v %+v", err, replay)
		}
		if _, ok := store.commands[receipt.Key]; !ok {
			t.Fatal("NOOP 回执必须经命令端口持久登记")
		}
	})
	t.Run("纪元不匹配拒绝取消", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateRunning, Epoch: 2}
		assertCode(t, secondError(newEngine(t, store, authority).Cancel(context.Background(),
			"run-1", "key-c", "1", 1)), specconst.CodeConflict)
	})
	t.Run("重复决定消费拒绝", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateWaiting, Epoch: 1, Seal: validSeal()}
		store.checkpoints["run-1"] = domain.Checkpoint{StateRef: "object-ref", FormatVersion: "v1"}
		store.decisions["decision-1"] = 2
		assertCode(t, secondError(newEngine(t, store, authority).Resume(context.Background(),
			"run-1", "key-r", "decision-1", 1)), specconst.CodeConflict)
	})
	t.Run("恢复扩大契约", func(t *testing.T) {
		store, authority := newFakeStore(), &fakeAuthority{seal: validSeal()}
		store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateRecoveryRequired, Epoch: 1}
		assertCode(t, secondError(newEngine(t, store, authority).Resume(context.Background(),
			"run-1", "key-r", "decision-1", 1)), specconst.CodeConflict)
	})
	t.Run("占位符误用为游标", func(t *testing.T) {
		_, err := newEngine(t, newFakeStore(), &fakeAuthority{}).ReadEvents("run-1", "UNAVAILABLE", 50)
		assertCode(t, err, specconst.CodeBadRequest)
	})
	t.Run("越过事件保留边界", func(t *testing.T) {
		_, err := newEngine(t, newFakeStore(), &fakeAuthority{}).ReadEvents("run-1", "expired", 50)
		assertCode(t, err, specconst.CodeConflict)
	})
	t.Run("越过序号保留边界", func(t *testing.T) {
		_, err := newEngine(t, newFakeStore(), &fakeAuthority{}).ReadEvents("run-1", "cursor-100001", 50)
		assertCode(t, err, specconst.CodeConflict)
	})
	t.Run("确空页不合成冲突", func(t *testing.T) {
		page, err := newEngine(t, newFakeStore(), &fakeAuthority{}).ReadEvents("run-1", "", 50)
		if err != nil || len(page.Events) != 0 || page.ResumeCursor != "cursor-0" {
			t.Fatalf("空页应正常返回且 resume_cursor 始终可用，得到 %v %+v", err, page)
		}
	})
}

func TestResumeCommandReplay(t *testing.T) {
	store, authority := proofStore(), &fakeAuthority{seal: validSeal()}
	store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateWaiting, Epoch: 1,
		Seal: validSeal(), LeaseOwner: "instance-a"}
	store.checkpoints["run-1"] = domain.Checkpoint{StateRef: "object-ref", FormatVersion: "v1"}
	engine := newEngine(t, store, authority)
	first, err := engine.Resume(context.Background(), "run-1", "key-r", "decision-1", 1)
	if err != nil || first.OperationID == "" {
		t.Fatalf("首次恢复受理失败: %v %+v", err, first)
	}
	replay, err := engine.Resume(context.Background(), "run-1", "key-r", "decision-1", 1)
	if err != nil || replay.OperationID != first.OperationID || replay.Digest != first.Digest {
		t.Fatalf("同键同参应返原恢复回执，得到 %v %+v", err, replay)
	}
	if store.runs["run-1"].Epoch != 2 {
		t.Fatal("同键同参重放不得再分配执行纪元或第二次消费决定")
	}
}

func TestCapabilitiesAndProof(t *testing.T) {
	t.Run("能力修订不一致", func(t *testing.T) {
		_, err := newEngine(t, newFakeStore(), &fakeAuthority{}).ListCapabilities(
			context.Background(), "stale-revision")
		assertCode(t, err, specconst.CodeConflict)
	})
	t.Run("权威未知不返假空目录", func(t *testing.T) {
		_, err := newEngine(t, newFakeStore(), &fakeAuthority{capErr: errors.New("unavailable")}).
			ListCapabilities(context.Background(), domain.RegistryRevisionV1())
		assertCode(t, err, specconst.CodeAuthorityUnavailable)
	})
	t.Run("首期本地切片状态", func(t *testing.T) {
		items, err := newEngine(t, newFakeStore(), &fakeAuthority{}).
			ListCapabilities(context.Background(), domain.RegistryRevisionV1())
		if err != nil || len(items) != 5 || items[4].Status != "DISABLED" {
			t.Fatalf("能力目录不符合首期切片: %v %+v", err, items)
		}
	})
	t.Run("BFF 调用证明接口", func(t *testing.T) {
		err := newEngine(t, proofStore(), &fakeAuthority{}).VerifyNodeProof(context.Background(),
			"bff", completeIntent(), "VERIFY", "tool-ref")
		assertCode(t, err, specconst.CodeForbidden)
	})
	t.Run("身份权威超时", func(t *testing.T) {
		err := newEngine(t, proofStore(), &fakeAuthority{proofErr: errors.New("timeout")}).
			VerifyNodeProof(context.Background(), "task-center", completeIntent(), "VERIFY", "tool-ref")
		assertCode(t, err, specconst.CodeIdentityUnavailable)
	})
	t.Run("持久意图缺失失败关闭", func(t *testing.T) {
		err := newEngine(t, newFakeStore(), &fakeAuthority{}).VerifyNodeProof(context.Background(),
			"task-center", completeIntent(), "VERIFY", "tool-ref")
		assertCode(t, err, specconst.CodeStorageUnavailable)
	})
	t.Run("租约过期不签发证明", func(t *testing.T) {
		store := proofStore()
		run := store.runs["run-1"]
		run.LeaseOwner = "instance-b"
		store.runs["run-1"] = run
		err := newEngine(t, store, &fakeAuthority{}).VerifyNodeProof(context.Background(),
			"task-center", completeIntent(), "VERIFY", "tool-ref")
		assertCode(t, err, specconst.CodeForbidden)
	})
	t.Run("自报阶段不得代替持久意图", func(t *testing.T) {
		store := proofStore()
		intent := store.intents["inv-1"]
		intent.AuthorityFact = domain.FactCommitted
		store.intents["inv-1"] = intent
		err := newEngine(t, store, &fakeAuthority{}).VerifyNodeProof(context.Background(),
			"task-center", completeIntent(), "VERIFY", "tool-ref")
		assertCode(t, err, specconst.CodeForbidden)
	})
}

func completeIntent() domain.CallIntent {
	return domain.CallIntent{NodeExecutionID: "node-1", InvocationID: "inv-1",
		ResourceVersionRef: "rv-1", Action: "model.call", Phase: "DISPATCHED",
		AuthorityFact: domain.FactUnknown, Epoch: 1}
}

// proofStore 只登记事务内已持久的调用意图、运行事实与有效租约，供机制层断言复用。
func proofStore() *fakeStore {
	store := newFakeStore()
	intent := completeIntent()
	intent.RunID = "run-1"
	store.intents[intent.InvocationID] = intent
	store.runs["run-1"] = domain.Run{ID: "run-1", State: domain.StateRunning,
		Epoch: 1, LeaseOwner: "instance-a"}
	return store
}

// assertCode 断言错误码，保证异常同时带错误码与错误描述。
func assertCode(t *testing.T, err error, want int) {
	t.Helper()
	var coded specconst.CodedError
	if !errors.As(err, &coded) || coded.Code != want || coded.Message == "" {
		t.Fatalf("期望带码错误 %d，得到 %v", want, err)
	}
}

// secondError 只取二元返回的错误，便于表驱动断言。
func secondError(_ interface{}, err error) error { return err }
