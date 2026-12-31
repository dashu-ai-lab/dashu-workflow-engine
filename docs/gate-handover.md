# 门禁移交记录（dashu-workflow-engine-dev）

按 `WEHA-07`／`WEHA-08`／D12／D15 与 tasks 8.6 登记开发线门禁移交。**移交 ≠ 解除 ≠ 启用**：本记录只把开发线材料与待签门禁移交给责任域签认方，归档或材料移交不解除 `GATE_PENDING`，不等于候选启用，也不改写契约冻结 0/9 的状态。不得声称已联签或已放行。

## 1. 移交范围

| 类别 | 移交材料 |
|---|---|
| 开发线四件套 | `docs/evidence-baseline.md`、`docs/fixture-blockers.md`、`docs/gate-pending.md`、`docs/conflict-register.md` |
| 移交记录 | 本文件 `docs/gate-handover.md` |
| 脚本 | `scripts/check_go_quality.py`、`scripts/build_contract_catalog.py`、`scripts/joint_validation_entry.py` |
| 变更制品 | `proposal.md`／`design.md`／`tasks.md` 与 6 个能力增量规格（45 条需求、各 2 个 WHEN/THEN 场景），增量规格不并入 `openspec/specs/` |
| 代码侧 | `dashu-workflow-engine` 全宿主开发线实现与静态／隔离测试输出（由并行实施组交付，本记录不代为断言其通过） |

## 2. 移交判据与不作证据的输出

- **静态校验**、**隔离联调**与 `openspec validate dashu-workflow-engine-dev --strict` **不作**责任域联签、真实联验或生产放行证据；`gofmt`、行宽／函数长度／中文注释比例／具名常量／表驱动 `t.Run`／禁用 `gomonkey` 等脚本复核同样只属开发线登记。
- 四项基线门禁的迁移前实测输出（含两处 FAIL 与沙箱阻塞）见 `docs/evidence-baseline.md` 第 1–3 节，如实登记、不写成通过；该文档第 9 节另记全宿主重建后的实施后复跑结果（通过，仍属「模拟」级），不抹去历史 FAIL、不提级证据；`Change 'dashu-workflow-engine-dev' is valid` 只是结构校验结果。
- 证据按「模拟／真实组件集成／隔离端到端／正式验收」四级标注，开发线输出只属「模拟」级，不提级、不误标。
- `t.Skip` 不算通过；隔离 PostgreSQL 双进程暂停恢复不提级为接管验收；不以跨域直写业务表代替被测流程。
- 基础 10 项／目标 11 项机器评审稿不得当发布清单；`scripts/build_contract_catalog.py` 的目录核对只作静态比对。

## 3. 待签项与阻塞项（移交后仍由责任域裁决）

`docs/gate-pending.md` 主表全部条目保持 `GATE_PENDING` 或「未测试」：§2.10 原事实查证、§2.11 能力批查、§2.12 DEBUG range、§2A W2/W3、`W1-J01` 持久围栏、§4.8／4.9A–4.9C 联合评审候选、`408002/408003`、两张候选围栏表、Graphon 候选内核、W3 并行分支／直接汇合／并行迭代、W3 人工介入、W3 活动运行消费等待决定、`WEDB-G1/G2/G3`、`WEDB-Q1–Q4`、26 条未测试适用 Case、`P1-10-18`／`P1-10-19`／`P1-10-20`。候选一律默认关闭、无路由注册、不生成生产客户端。

`docs/fixture-blockers.md` 的阻塞项保持单列：真实组件夹具、arm64 原生同条件复测、责任域联签、生产放行与双实例故障用例 `P1-10-18`。六类冲突与四层分工、迁移前与候选差异见 `docs/conflict-register.md`，只登记不静默改写。

## 4. 复核与顺序口径

- 8.1 六项门禁输出、8.2 可重复联调入口、8.3 设计侧判据核对、8.4 最终复核的登记见 `docs/evidence-baseline.md` 与 `docs/conflict-register.md` §8.3；设计侧核对只登记状态／差异／责任域，不勾选签认。
- 变更顺序（固化）：契约改动 → 状态清单 → API 分册／附件 → 技术方案 → 时序图 → 验收清单 → 代码；本变更位于末位代码侧，未改写上游文档链、`openspec/specs/` 主规格与两台评审稿 SQL。
- 后续若出现新的跨服务契约差异，先由责任域评审确认并统一更新文档链，再恢复开发或裁决放行。

## 5. 无销项声明

本记录交付时：全部 `GATE_PENDING` 条目与未测试 Case **无一项被勾选销项**，无条目被提级为已联签、已冻结、已启用或已放行；`docs/gate-pending.md` 的每项都保留「登记内容／默认关闭行为／责任域／状态／所需证据」；`tasks.md` 的勾选状态不因本记录或开发线材料交付而变更。首份正式验收交付物与放行记录仍由责任域签认方给出。
