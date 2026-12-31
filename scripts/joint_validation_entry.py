#!/usr/bin/env python3
"""工作流引擎开发线可重复联调入口骨架（tasks 8.2、WEHA-08、04 规范 §3.1）。

按 04 §3.1 六步逐步输出「登记／跳过原因」：自动注册数据、回读标识、补齐前置、
执行复测、可重入与数据隔离、授权与外部依赖。检测必需环境变量与责任域联签标记，
缺夹具时明确输出阻塞且非零退出。骨架不执行联调动作：不以跨域直写业务表代替
被测流程、不把 t.Skip 当通过、不输出任何联签或放行结论，只作开发线「模拟」级
登记。GATE_PENDING 与未测试 Case 不因本入口提级或销项。

用法：
    python3 scripts/joint_validation_entry.py --check
    python3 scripts/joint_validation_entry.py
"""

from __future__ import annotations

import argparse
import os
import sys

BLOCKED_EXIT = 2

STAGES: list[tuple[str, str]] = [
    ("自动注册数据", "按正式管理接口或业务用例注册数据，不跨域直写业务表"),
    ("回读标识", "回读 run_id／operation_id 等稳定标识并核对原关联"),
    ("补齐前置", "补齐封存版本、授权与根任务等前置条件，等待真实回执"),
    ("执行复测", "按同条件复测并登记原始输出，不把 t.Skip 当通过"),
    ("可重入与数据隔离", "同键重放不产生重复副作用，隔离环境内数据互不影响"),
    ("授权与外部依赖", "逐次在线验权、外部权威回执与依赖失败关闭分别确认"),
]

REQUIRED_ENV: list[tuple[str, str]] = [
    ("DASHU_WORKFLOW_RUNTIME_DSN", "workflow_execution 运行库独立连接（只登记名称，不读取明文）"),
    ("DASHU_WORKFLOW_CHECKPOINT_DSN", "workflow_checkpoint_objects 对象库独立连接"),
    ("DASHU_WORKFLOW_JOINT_SIGN_OFF", "责任域联签标记"),
]

FIXTURE_CONDITIONS: list[tuple[str, str]] = [
    ("DASHU_WORKFLOW_FIXTURE_READY", "真实组件夹具就绪标记（双实例、最小权限角色与 TLS/CA）"),
    ("DASHU_WORKFLOW_ARM64_RETEST", "arm64 原生同条件复测标记"),
]

EVIDENCE_LEVELS = [
    ("模拟", "静态计划、机制层不变量与骨架登记（本入口输出只属此级）"),
    ("真实组件集成", "真实协议与已声明依赖的组件回执，未取得"),
    ("隔离端到端", "隔离环境内完整业务闭环与真实回执，骨架不代为执行"),
    ("正式验收", "仅由责任域签认方给出，入口不自动提级"),
]


def print_plan() -> None:
    """输出六步静态计划、所需条件与四级证据标注。"""
    print("证据级别：模拟；本步骤只输出顺序与所需条件，不作联验登记以外的结论。")
    for index, (name, meaning) in enumerate(STAGES, 1):
        print(f"  {index}. {name}：{meaning}")
    print("必需环境变量与责任域联签标记（只登记名称，不读取或打印明文）：")
    for name, meaning in REQUIRED_ENV + FIXTURE_CONDITIONS:
        print(f"  {name}：{meaning}")
    for level, meaning in EVIDENCE_LEVELS:
        print(f"  证据等级 {level}＝{meaning}")


def missing_conditions() -> list[str]:
    """返回缺失的必需环境变量与夹具条件名称（含中文说明）。"""
    return [
        f"{name}（{meaning}）"
        for name, meaning in REQUIRED_ENV + FIXTURE_CONDITIONS
        if not os.environ.get(name)
    ]


def run() -> int:
    """逐步登记／说明跳过原因，缺夹具时精确登记阻塞并非零退出。"""
    print("联调入口骨架：按 04 §3.1 六步逐步登记，不执行跨域直写业务表。")
    print("边界口径：t.Skip 不算通过；不以跨域直写业务表代替被测流程；"
          "禁止跨库外键／JOIN、共享写账号与跨领域事务。")
    for index, (name, meaning) in enumerate(STAGES, 1):
        print(f"  {index}. {name} —— 登记：{meaning}")
        print(f"     跳过原因：骨架不代为执行联调动作，须由责任域按 "
              f"04 §3.1 提供真实夹具、正式管理接口与联签标记；"
              f"不以隔离 PostgreSQL 双进程暂停恢复提级为接管验收。")
    print("证据级别：模拟（骨架登记）；真实组件集成与正式验收未取得。")

    missing = missing_conditions()
    if missing:
        print("阻塞：缺夹具或联签标记，联调入口不执行，退出非零。")
        for condition in missing:
            print(f"  缺 {condition}")
        print("  GATE_PENDING 与 26 条未测试 Case 不提级、不销项；"
              "精确条件与责任域见 docs/fixture-blockers.md、docs/gate-pending.md。")
        return BLOCKED_EXIT

    print("登记完成：必需条件名目齐备，仍须责任域签认方给出正式验收证据；"
          "本入口不提级、不销项、不代替被测流程。")
    print("  GATE_PENDING 全部保持默认关闭；移交 ≠ 解除 ≠ 启用。")
    return 0


def main() -> int:
    """--check 输出静态计划；默认运行逐步登记与阻塞检查。"""
    parser = argparse.ArgumentParser(description="工作流引擎开发线可重复联调入口骨架")
    parser.add_argument("--check", action="store_true", help="只输出静态计划与所需条件")
    args = parser.parse_args()
    if args.check:
        print_plan()
        return 0
    return run()


if __name__ == "__main__":
    sys.exit(main())
