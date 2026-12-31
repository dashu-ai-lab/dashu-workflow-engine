# dashu-workflow-engine

工作流引擎独立部署宿主。模块名 `dashu-workflow-engine`，单一组合根位于 `cmd/workflow-engine`，
分层为 `internal/adapter`（transport）→ `internal/application` → `internal/domain` ← `internal/infrastructure`。
`import` 依次按 Golang 标准库、本仓业务代码库（`dashu-workflow-engine/...`）、第三方库分组，组间空行分隔，由
`scripts/check_go_quality.py` 复核；当前模块无第三方依赖，故只有前两组。

## 入口与配置

配置统一使用 `DASHU_WORKFLOW_` 前缀：`LISTEN`、`TLS_CERT`、`TLS_KEY`、`RUNTIME_DSN`、
`CHECKPOINT_DSN`、`TENANT`、`ENVIRONMENT`、`WORK_SCOPE`、`CURSOR_KEY`、
`CHECKPOINT_ACTIVE_KEY`、`INSTANCE`。两个 DSN 必须分属独立账号，非回环监听必须配置 TLS。

```bash
go build ./...
./workflow-engine --check-config      # 只做静态配置预检，不作就绪证明
./workflow-engine --check-assembly    # 只做静态装配预检，不打开连接池或监听
```

默认构建不注入权威工厂，启动会以带码错误与错误描述拒绝；`/healthz` 与 `/readyz` 只回
`NOT_READINESS_EVIDENCE`，属宿主级只读探针、不在九项 `/internal/v1` 契约目录内，不构成依赖就绪或放行证明。
真实权威工厂由部署方注入；租户／环境由组合根配置注入，稳定服务调用方取在线身份权威返回的已验证工作负载标识，
任务与尝试的持久绑定由任务中心权威端口确认，键域与规范化摘要不含 `Bearer`、`traceparent` 或派生的 `run_id`。

## 开发线复核

```bash
go test ./... -count=1
go vet ./...
go test -race ./...
openspec validate dashu-workflow-engine-dev --strict
python3 scripts/check_go_quality.py
python3 scripts/check_go_quality.py --self-test
python3 scripts/build_contract_catalog.py
python3 scripts/joint_validation_entry.py --check
```

正式契约为九项，目录见 `internal/adapter/httpapi/catalog.go` 与
`openapi.workflow-engine.target.v1.yaml` 的正式分册部分；目标评审稿中两项候选增量不注册。

## 边界

`database/{workflow_execution,workflow_checkpoint_objects}/schema.sql` 仅作评审稿只读对齐；
候选默认关闭、门禁状态与证据等级见 `docs/gate-pending.md`、`docs/conflict-register.md`、
`docs/fixture-blockers.md`、`docs/evidence-baseline.md` 与 `docs/gate-handover.md`。
静态校验、隔离联调与严格校验不作责任域联签、真实联验或生产放行证据，**移交 ≠ 解除 ≠ 启用**。
