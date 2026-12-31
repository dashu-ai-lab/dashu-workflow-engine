#!/usr/bin/env python3
"""九项正式契约目录核对入口（WECA-01、tasks 1.6、D3）。

用标准库正则轻量解析 openapi.workflow-engine.target.v1.yaml 的
`^  /...` 路径与紧随的 post:/get: 及 operationId:，与脚本内维护的正式九项目录
比对，并断言目标评审稿中 getWorkflowRunDispatchReceipt 与
checkWorkflowNodeCapabilities 属候选且不在正式目录。基础 10 项／目标 11 项机器稿
均为评审稿，不得当作发布清单。核对不通过则非零退出；静态核对不作责任域联签、
契约冻结、真实联验或放行证据。

用法：
    python3 scripts/build_contract_catalog.py
    python3 scripts/build_contract_catalog.py --yaml /path/to/openapi.workflow-engine.target.v1.yaml
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TARGET_YAML = ROOT / "openapi.workflow-engine.target.v1.yaml"
BASE_YAML = ROOT / "openapi.workflow-engine.v1.yaml"

# 正式九项目录：API 正式版 §2.1–§2.9，唯一发布清单口径。
OFFICIAL_CATALOG: list[tuple[str, str, str]] = [
    ("POST", "/internal/v1/workflow-runs", "startWorkflowRun"),
    ("GET", "/internal/v1/workflow-runs/{run_id}", "getWorkflowRun"),
    ("GET", "/internal/v1/workflow-runs/{run_id}/events", "listWorkflowRunEvents"),
    ("GET", "/internal/v1/workflow-runs/{run_id}/node-executions", "listWorkflowNodeExecutions"),
    ("POST", "/internal/v1/workflow-runs/{run_id}/cancellations", "cancelWorkflowRun"),
    ("POST", "/internal/v1/workflow-runs/{run_id}/resumptions", "resumeWorkflowRun"),
    ("GET", "/internal/v1/workflow-run-operations/{operation_id}", "getWorkflowRunOperation"),
    ("GET", "/internal/v1/workflow-node-capabilities", "listWorkflowNodeCapabilities"),
    ("POST", "/internal/v1/workflow-node-proof-verifications", "verifyWorkflowNodeProof"),
]

# 目标评审稿中的候选增量（§2.10 原事实查证、§2.11 能力批查），默认关闭。
CANDIDATE_OPERATION_IDS = (
    "getWorkflowRunDispatchReceipt",
    "checkWorkflowNodeCapabilities",
)

PATH_RE = re.compile(r"^  (/\S*):\s*$")
METHOD_RE = re.compile(r"^    (get|post|put|delete|patch|head|options):\s*$", re.IGNORECASE)
OPERATION_ID_RE = re.compile(r"^\s{6}operationId:\s*([A-Za-z0-9_.-]+)\s*$")


def parse_operations(text: str) -> list[tuple[str, str, str]]:
    """按路径 → 方法 → operationId 的紧随顺序提取三元组。"""
    operations: list[tuple[str, str, str]] = []
    path: str | None = None
    method: str | None = None
    for line in text.splitlines():
        match = PATH_RE.match(line)
        if match:
            path, method = match.group(1), None
            continue
        if path is None:
            continue
        match = METHOD_RE.match(line)
        if match:
            method = match.group(1).upper()
            continue
        match = OPERATION_ID_RE.match(line)
        if match and method is not None:
            operations.append((method, path, match.group(1)))
            method = None
    return operations


def describe(item: tuple[str, str, str]) -> str:
    """给出三元组的中文可读形态。"""
    method, path, operation_id = item
    return f"{method} {path} {operation_id}"


def compare(operations: list[tuple[str, str, str]]) -> list[str]:
    """核对正式九项、候选隔离与未登记操作，返回中文违规原因。"""
    issues: list[str] = []
    official_by_id = {item[2]: item for item in OFFICIAL_CATALOG}
    parsed_by_id = {item[2]: item for item in operations}

    for item in OFFICIAL_CATALOG:
        found = parsed_by_id.get(item[2])
        if found is None:
            issues.append(f"正式目录缺少操作 {item[2]}（{describe(item)}）")
        elif found != item:
            issues.append(
                f"正式目录操作 {item[2]} 的三元组不一致：目标稿为 {describe(found)}，"
                f"正式版为 {describe(item)}"
            )

    for candidate in CANDIDATE_OPERATION_IDS:
        if candidate not in parsed_by_id:
            issues.append(f"目标评审稿缺少应登记的候选 {candidate}")
        elif candidate in official_by_id:
            issues.append(f"候选 {candidate} 被误列入正式九项目录")
        else:
            method, path, _ = parsed_by_id[candidate]
            print(f"  候选（默认关闭、不注册）：{method} {path} {candidate}")

    for item in operations:
        if item[2] in official_by_id or item[2] in CANDIDATE_OPERATION_IDS:
            continue
        issues.append(f"目标评审稿出现未登记的操作 {describe(item)}，须按候选或冲突台账登记")
    return issues


def main() -> int:
    """输出中文核对结果；不通过则以非零码退出。"""
    parser = argparse.ArgumentParser(description="九项正式契约目录与目标评审稿核对")
    parser.add_argument("--yaml", default=str(TARGET_YAML), help="目标评审稿路径")
    args = parser.parse_args()
    target = Path(args.yaml)
    if not target.is_file():
        print(f"核对失败：目标评审稿不存在 {target}")
        return 1
    operations = parse_operations(target.read_text(encoding="utf-8"))
    official_ids = {item[2] for item in OFFICIAL_CATALOG}

    print("正式九项目录核对（API 正式版 §2.1–§2.9）：")
    for item in OFFICIAL_CATALOG:
        state = "一致" if item in operations else "缺失或不一致"
        print(f"  {describe(item)} —— {state}")
    print("候选增量断言（不得在正式目录、须默认关闭）：")
    issues = compare(operations)

    print(f"目标评审稿共 {len(operations)} 项，其中正式目录 {len(official_ids & {o[2] for o in operations})} 项，"
          f"候选 {len(set(CANDIDATE_OPERATION_IDS) & {o[2] for o in operations})} 项。")
    print("基础 10 项／目标 11 项机器稿均为评审稿，不作为发布清单；"
          "正式发布清单以状态清单与 API 正式版（九项）为准。")
    if BASE_YAML.is_file():
        base = parse_operations(BASE_YAML.read_text(encoding="utf-8"))
        print(f"基础机器稿 {BASE_YAML.name} 共 {len(base)} 项，评审稿，不作为发布清单。")

    if issues:
        for issue in issues:
            print(f"核对失败：{issue}")
        print(f"目录核对不通过：{len(issues)} 项差异；候选不因核对结果启用或联签")
        return 1
    print("目录核对通过：正式九项三元组一致，两项候选属目标评审稿且不在正式目录；"
          "静态核对不作责任域联签、契约冻结、真实联验或放行证据")
    return 0


if __name__ == "__main__":
    sys.exit(main())
