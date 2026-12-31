# 开发线基线与可复验证据

变更 ID：`dashu-workflow-engine-dev`；工程：`dashu-workflow-engine`；环境口径 **go1.27.5 darwin/arm64**。本文件按 `WEHA-06`／`WEHA-08`／D12／D15 登记开发线基线与可复验命令，输出为**实测**结果的如实摘录（无密钥、令牌或敏感正文），**不得写成通过**：两处 FAIL 与沙箱阻塞单列，不视为通过、不提级证据、不勾选销项。本文件不作责任域联签、契约冻结、真实联验或有权发布人放行证据。

## 1. 环境口径与四项基线命令实测结果

| 项 | 口径 |
|---|---|
| Go 工具链 | `go1.27.5 darwin/arm64`（本机交付侧登记口径） |
| 模块名 | 统一 `dashu-workflow-engine`；迁移前 `dashu-ai/workflow-engine` 只作历史证据登记 |
| 契约基准 | API 正式版（九项）与 `openapi.workflow-engine.target.v1.yaml`（目标评审稿共 11 项，含 2 项候选） |
| SQL 口径 | `database/workflow_execution/schema.sql`、`database/workflow_checkpoint_objects/schema.sql` 两份评审稿，非冻结，只读对齐 |
| 门禁初值 | 六类冲突台账、`GATE_PENDING`／候选开关清单见 `docs/conflict-register.md`、`docs/gate-pending.md` |

```
$ openspec validate dashu-workflow-engine-dev --strict
Change 'dashu-workflow-engine-dev' is valid

$ go test ./... -count=1
FAIL
  cmd/workflow-engine/main_test.go:132 写 /var/folders/.../fixture.pem 被 operation not permitted（沙箱限制，单列阻塞）
  internal/adapter/httpapi/w1_contract_test.go:54 报「W1 路径有 10 条，分册要求 9 条」
  其余 7 个包 ok（逐包清单以复跑原始输出为准，不在此补造包名与耗时）

$ go vet ./...
（无输出，静态检查通过；只属开发线「模拟」级，不提级为联签／冻结／真实联验／放行）

$ go test -race ./...
FAIL
  同样两处 FAIL：cmd/workflow-engine/main_test.go:132 的沙箱 operation not permitted；
  internal/adapter/httpapi/w1_contract_test.go:54 的「W1 路径有 10 条，分册要求 9 条」
```

严格校验结果 `Change 'dashu-workflow-engine-dev' is valid` 只说明 OpenSpec 制品通过 `--strict` 结构校验，属开发线「模拟」级；**不代表**契约冻结、责任域联签、真实联验或生产放行，`GATE_PENDING` 与未测试 Case 无一项销项。`go vet ./...` 无输出为静态检查通过，同样不提级。两处 FAIL 不因其他包 ok 或静态检查通过而被抹去。

## 2. 阻塞项（单列，不视为通过）

| 阻塞 | 精确条件 | 当前证据 | 证据级别 |
|---|---|---|---|
| 沙箱写文件限制 | `cmd/workflow-engine/main_test.go:132` 写 `/var/folders/.../fixture.pem` 被 `operation not permitted` | `go test ./... -count=1` 与 `go test -race ./...` 两处 FAIL；属沙箱限制，单列阻塞，不视为通过、不绕过 | 缺（沙箱阻塞） |
| W1 路径条数不一致 | `internal/adapter/httpapi/w1_contract_test.go:54` 报「W1 路径有 10 条，分册要求 9 条」 | 两组测试同一处 FAIL；须由宿主装配责任域按正式九项目录复核，不以基础 10 项／目标 11 项机器稿当发布清单 | 模拟（FAIL） |
| 真实组件夹具、arm64 原生同条件复测、责任域联签、生产放行、`P1-10-18` 双实例用例 | 详见 `docs/fixture-blockers.md` | 四项基线无此类证据；26 条适用 Case 未测试 | 缺／模拟 |

不以 `t.Skip` 当作通过：缺失外部夹具一律显式登记跳过原因并单列，跳过分支不计入通过项；`[no test files]` 包在复跑输出中逐包列出。

## 3. 各组复验命令（仅开发线证据）

```
$ openspec validate dashu-workflow-engine-dev --strict
$ go test ./... -count=1
$ go vet ./...
$ go test -race ./...
$ python3 scripts/check_go_quality.py                 # 静态质量门禁（可加 --root 指定扫描根）
$ python3 scripts/check_go_quality.py --self-test      # 内存反例注入自检
$ python3 scripts/build_contract_catalog.py           # 九项契约目录与目标稿核对
$ python3 scripts/joint_validation_entry.py --check   # 04 §3.1 六步静态计划
$ python3 scripts/joint_validation_entry.py           # 六步登记／跳过原因与阻塞检查
```

每完成一组按 tasks 组口径复跑对应 Go 测试与严格校验；复跑输出只作**开发线证据**，按四级标注，不得改写本文件已登记的实测 FAIL 记录，也不得以复跑结果解除 `GATE_PENDING`。

## 4. 8.1 六项门禁输出

| 门禁 | 实测／开发线结果 | 标注 |
|---|---|---|
| `openspec validate dashu-workflow-engine-dev --strict` | `Change 'dashu-workflow-engine-dev' is valid` | 模拟（结构校验，不提级） |
| `go test ./... -count=1` | FAIL：两处（`main_test.go:132` 沙箱 `operation not permitted`；`w1_contract_test.go:54` 路径 10 条对 9 条），其余 7 个包 ok | 模拟（含阻塞，不视为通过） |
| `go vet ./...` | 无输出，静态检查通过 | 模拟（不提级） |
| `go test -race ./...` | 同样两处 FAIL | 模拟（含阻塞，不视为通过） |
| 静态质量脚本 `check_go_quality.py` | 本次交付实测 `--self-test` 检出超长行／过长函数／`gomonkey`／缺中文注释四类反例；基线全量检查结果以各组复跑输出为准，不在此声称通过 | 模拟（脚本自检） |
| 契约目录核对 `build_contract_catalog.py` | 本次交付实测在 `openapi.workflow-engine.target.v1.yaml` 上完成正式九项核对，并断言 `getWorkflowRunDispatchReceipt`／`checkWorkflowNodeCapabilities` 为候选且不在正式目录 | 模拟（目录静态核对，不作发布清单） |

六项结果如实齐全，失败与跳过项单列；`gofmt`、行宽 ≤120、函数 ≤80 行、简体中文有效注释 ≥30%、具名常量、表驱动 `t.Run`、禁用 `gomonkey` 由静态脚本复核，阈值不放宽。证据按四级标注且无误标：以上六项全部只属「模拟」级。

## 5. 8.2 可重复联调入口

`scripts/joint_validation_entry.py` 按 04 §3.1 六步（自动注册数据、回读标识、补齐前置、执行复测、可重入与数据隔离、授权与外部依赖）逐步输出「登记／跳过原因」，检测 `DASHU_WORKFLOW_RUNTIME_DSN`、`DASHU_WORKFLOW_CHECKPOINT_DSN` 与责任域联签标记；缺夹具时明确输出阻塞且非零退出。入口为骨架，只作隔离端到端登记：不跨域直写业务表、不把 `t.Skip` 当通过、不输出联签或放行结论。真实组件集成与正式验收仍未取得，条件与责任域见 `docs/fixture-blockers.md`。

## 6. 8.3 设计侧判据核对

按 `WEHA-07`／D10 与 tasks 8.3 复核设计侧判据与变更顺序（契约改动 → 状态清单 → API 分册／附件 → 技术方案 → 时序图 → 验收清单 → 代码），逐项状态／差异／责任域见 `docs/conflict-register.md`「8.3 设计侧判据核对（仅登记，不提级）」。静态核对只登记状态，不勾选签认、不解除 `GATE_PENDING`、不把严格校验或静态断言写成放行证据；本变更位于末位代码侧，未改写上游文档链与 `openspec/specs/` 主规格正文。

## 7. 8.4 最终复核

复核 `docs/evidence-baseline.md`／`docs/fixture-blockers.md`／`docs/gate-pending.md`／`docs/conflict-register.md` 四件套与 `docs/gate-handover.md`、三个 `scripts/` 脚本；并按 tasks 8.5 复核 `openspec status --change dashu-workflow-engine-dev` 与严格校验（结果由后续组给出，不在此预填）。复核判据：缺真实组件夹具、arm64 原生同条件复测、责任域联签与生产放行均单列为阻塞或 `GATE_PENDING`；26 条未测试 Case 与 `P1-10-18`／`P1-10-19`／`P1-10-20` 无销项；6 个增量规格不并入 `openspec/specs/`，归档只作材料移交，**移交 ≠ 解除 ≠ 启用**。

## 8. 证据等级（模拟／真实组件集成／隔离端到端／正式验收）

| 等级 | 定义 | 本变更状态 |
|---|---|---|
| 模拟 | 静态校验、`openspec validate --strict`、静态脚本自检、目录核对、隔离 Fake／Stub 与机制层断言 | **本文件六项门禁输出与全部开发线输出只属此级** |
| 真实组件集成 | 真实两库角色、TLS/CA、可信身份、权威工厂与已声明依赖的真实组件回执 | 未取得，单列为阻塞 |
| 隔离端到端 | 隔离环境内完整业务闭环与真实回执、可重入与数据隔离 | 仅联调入口骨架登记，未取得验收级结论 |
| 正式验收 | 仅由责任域签认方给出，含 arm64 原生同条件复测、26 条 Case、`P1-10-18` 双实例接管与有权发布人记录 | 未取得，全部 `GATE_PENDING` |

四级分级固定，不提级、不误标：开发线输出只属「模拟」级；静态校验、隔离联调与严格校验不作责任域联签、真实联验或生产放行证据。

## 9. 实施后开发线复验（不改写第 1–3 节基线）

本节只登记全宿主重建后的开发线复跑结果，**不改写、不抹去**上文迁移前基线中两处实测 FAIL 记录；两者同属「模拟」级，不构成 arm64 原生同条件复测或正式验收。

| 门禁 | 实施后实测 | 标注 |
|---|---|---|
| `go build ./...` | 无输出，通过 | 模拟 |
| `go test ./... -count=1` | 6 个测试包全部 ok，`internal/platform/specconst` 无测试文件；`internal/application` 的 W3 双实例骨架 3 个子用例显式 `t.Skip` 并登记未测试 | 模拟（含显式跳过，不视为通过） |
| `go vet ./...` | 无输出，通过 | 模拟 |
| `go test -race ./...` | 6 个测试包全部 ok，`internal/platform/specconst` 无测试文件 | 模拟 |
| `openspec validate dashu-workflow-engine-dev --strict` | `Change 'dashu-workflow-engine-dev' is valid` | 模拟 |
| `python3 scripts/build_contract_catalog.py` | 正式九项一致、两项候选显式隔离，基础 10 项／目标 11 项评审稿不作发布清单 | 模拟 |
| `python3 scripts/check_go_quality.py --self-test` | 8 组内存反例均被检出、阈值未放宽（新增 import 分组混排与分组顺序两类） | 模拟（脚本自检） |
| `python3 scripts/check_go_quality.py` | 检查 36 个 Go 文件，违规 0 项；`gofmt -l` 为空 | 模拟（不提级） |
| `python3 scripts/joint_validation_entry.py --check` | 六步登记／跳过原因齐全，缺真实夹具与联签仍为阻塞 | 隔离端到端登记（骨架） |

tasks 8.1 的六项门禁输出在此汇总齐全：`openspec validate --strict`、`go test ./... -count=1`、
`go vet ./...`、`go test -race ./...`、静态质量脚本、契约目录核对。失败与跳过项单列（迁移前基线两处 FAIL、
沙箱写文件阻塞、W3 骨架 3 个显式 `t.Skip`），证据按四级标注且无误标：以上全部只属「模拟」级或隔离联调骨架登记，
不作责任域联签、契约冻结、真实联验或生产放行证据。

`docs/fixture-blockers.md`／`docs/gate-pending.md` 的 `GATE_PENDING` 与未测试 Case 无一项销项；`docs/gate-handover.md` 保持「移交 ≠ 解除 ≠ 启用」。

## 10. 矛盾修复后开发线复验（不改写第 1–9 节基线）

本节只登记「修复存在矛盾的地方，并同步至 OpenSpec 文档」一轮的开发线复跑结果：不抹去第 1–3 节迁移前基线两处 FAIL、不改写第 9 节实施后复跑，全部只属「模拟」级，不作责任域联签、契约冻结、真实联验或生产放行证据。

| 门禁 | 本次实测 | 标注 |
|---|---|---|
| `gofmt -l $(find cmd internal -name '*.go')` | 无输出 | 模拟 |
| `go build ./...` | 无输出，通过 | 模拟 |
| `go test ./... -count=1` | 6 个测试包全部 ok，`internal/platform/specconst` 无测试文件；W3 骨架 3 个子用例仍显式 `t.Skip` | 模拟（含显式跳过，不视为通过） |
| `go vet ./...` | 无输出，通过 | 模拟 |
| `go test -race ./...` | 6 个测试包全部 ok | 模拟 |
| `python3 scripts/check_go_quality.py` | 检查 36 个 Go 文件，违规 0 项 | 模拟（阈值未放宽） |
| `python3 scripts/check_go_quality.py --self-test` | 8 组内存反例均被检出 | 模拟（脚本自检） |
| `python3 scripts/build_contract_catalog.py` | 正式九项一致、两项候选显式隔离 | 模拟（目录静态核对） |
| `python3 scripts/joint_validation_entry.py --check` | 六步登记／跳过原因齐全，缺真实夹具与联签仍为阻塞 | 隔离端到端登记（骨架） |
| `openspec validate dashu-workflow-engine-dev --strict` | `Change 'dashu-workflow-engine-dev' is valid` | 模拟（结构校验） |
| `openspec instructions apply --change "dashu-workflow-engine-dev" --json` | `all_done`，53/53，剩余 0 项 | 模拟（任务状态） |

定向复核：代码侧已清除硬编码 `Bound`、`Caller: ctx.Bearer`／写死租户环境、以实例名拼键域、固定 `leaseValid=true` 与请求自报阶段、`ValidateUUID` 未接线、空页合成冲突、未知节点类型可编译、26 条 Case 聚合登记及命名如头实为值的未用常量；26 条 Case 改为 `untested-case-01`…`untested-case-26` 逐项登记并逐项 `t.Run` 断言。台账与 OpenSpec 制品已同步探针边界、`405` 例外、`import` 分组顺序、W3 目标路径默认不可达、模块名与 `go.sum` 口径，且不改写 `openspec/specs/` 主规格正文。

本轮同样不解除任何 `GATE_PENDING` 条目、不勾选 26 条未测试 Case、不启用候选或 Graphon/W3 目标路径；`docs/gate-handover.md` 仍为「移交 ≠ 解除 ≠ 启用」，归档与 `/opsx:archive` 未发起。
