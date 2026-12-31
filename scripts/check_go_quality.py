#!/usr/bin/env python3
"""工作流引擎开发线 Go 质量静态门禁（WEHA-06、D12、04 规范 §5）。

只检查 <root>/internal 与 <root>/cmd 下的 Go 文件：gofmt、行宽 ≤120 字符、
函数 ≤80 物理行、含简体中文的有效注释行占非空非注释代码行 ≥30%、
禁用 gomonkey、函数体内禁止裸六位字面量（可在 specconst 包内定义具名常量），
import 按 Golang 标准库／业务代码库／第三方库依次分组，测试文件须含表驱动 t.Run。
任一违规非零退出并打印中文原因；扫描不到文件时不报错，但阈值一律不放宽。
静态核对不作责任域联签、真实联验或放行证据。

用法：
    python3 scripts/check_go_quality.py
    python3 scripts/check_go_quality.py --root /path/to/dashu-workflow-engine
    python3 scripts/check_go_quality.py --self-test
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MAX_COLUMNS = 120
MAX_FUNCTION_LINES = 80
MIN_COMMENT_RATIO = 0.30
CJK = re.compile(r"[\u4e00-\u9fff]")
BANNED = re.compile(r"gomonkey|github\.com/agiledragon")
SIX_DIGIT = re.compile(r"(?<![\w.])\d{6}(?![\w.])")
# 业务代码库以本模块前缀识别；含点号的路径首段视为第三方库，其余为 Golang 标准库。
IMPORT_MODULE_PREFIX = "github.com/dashu-ai-lab/dashu-workflow-engine/"
IMPORT_QUOTE = re.compile(r'"([^"]+)"')


def strip_string_content(line: str) -> str:
    """把字符串／rune 字面量内容替换为空格，避免括号与数字被误判。"""
    out: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(line):
        char = line[index]
        if quote:
            if char == "\\" and quote != "`":
                out.append(" ")
                index += 2
                continue
            if char == quote:
                quote = None
                out.append(char)
            else:
                out.append(" ")
            index += 1
            continue
        if char in ('"', "'", "`"):
            quote = char
            out.append(char)
        else:
            out.append(char)
        index += 1
    return "".join(out)


def strip_line_comment(line: str) -> str:
    """剥离字符串字面量之外的行注释。"""
    code = strip_string_content(line)
    position = code.find("//")
    return code[:position] if position >= 0 else code


def function_ranges(lines: list[str]) -> list[tuple[int, int]]:
    """按花括号配平给出 func 声明的物理行区间（含空行与注释）。"""
    result: list[tuple[int, int]] = []
    start: int | None = None
    depth = 0
    saw_brace = False
    for number, line in enumerate(lines, 1):
        code = strip_line_comment(line)
        if start is None and re.match(r"^\s*func\s", code):
            start, depth, saw_brace = number, 0, False
        if start is not None:
            depth += code.count("{") - code.count("}")
            if "{" in code:
                saw_brace = True
            if saw_brace and depth <= 0:
                result.append((start, number))
                start, depth, saw_brace = None, 0, False
    return result


def constant_declaration_lines(lines: list[str]) -> set[int]:
    """标出具名常量声明所在行，表内字面值不按散落的裸数字处理。"""
    declared: set[int] = set()
    in_block = False
    for number, line in enumerate(lines, 1):
        code = strip_line_comment(line).strip()
        if in_block:
            declared.add(number)
            if code.startswith(")"):
                in_block = False
            continue
        if re.match(r"^const\s*(\(|\w+\s*=)", code):
            declared.add(number)
            if code.startswith("const ("):
                in_block = True
    return declared


def import_group(path: str) -> int:
    """分组序号依次为 Golang 标准库、业务代码库、第三方库。"""
    if path.startswith(IMPORT_MODULE_PREFIX):
        return 1
    if "." in path.split("/")[0]:
        return 2
    return 0


def import_group_issues(lines: list[str], source: str) -> list[str]:
    """核对 import 块内分组顺序与空行分隔，测试代码同样适用。"""
    issues: list[str] = []
    for start, line in enumerate(lines, 1):
        if line.strip() != "import (":
            continue
        body: list[list[int]] = [[]]
        for number, entry in enumerate(lines[start:], start + 1):
            if entry.strip() == ")":
                break
            if not entry.strip():
                if body[-1]:
                    body.append([])
                continue
            match = IMPORT_QUOTE.search(entry)
            if match:
                body[-1].append(import_group(match.group(1)))
        groups = [set(group) for group in body if group]
        for number, group in enumerate(groups, start):
            if len(group) != 1:
                issues.append(f"{source}:{number} import 分组混排，"
                              "须按 Golang 标准库／业务代码库／第三方库依次分开")
        order = [next(iter(group)) for group in groups if len(group) == 1]
        if any(current <= previous for previous, current in zip(order, order[1:])):
            issues.append(f"{source}:{start} import 分组顺序应为 Golang 标准库／"
                          "业务代码库／第三方库")
    return issues


def comment_stats(lines: list[str]) -> tuple[int, int]:
    """统计含简体中文的有效注释行与非空非注释代码行。"""
    chinese = 0
    code = 0
    in_block = False
    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        if in_block:
            if CJK.search(stripped):
                chinese += 1
            if "*/" in stripped:
                in_block = False
            continue
        if stripped.startswith("/*"):
            if CJK.search(stripped):
                chinese += 1
            if "*/" not in stripped:
                in_block = True
            continue
        if stripped.startswith("//"):
            if CJK.search(stripped) and not stripped.startswith(("//go:", "//nolint")):
                chinese += 1
            continue
        code += 1
    return chinese, code


def check_source(text: str, path: str) -> list[str]:
    """纯函数：核对单份源码文本，返回中文违规原因列表。"""
    issues: list[str] = []
    lines = text.splitlines()
    # import 分组规则对生产代码与测试代码同样生效。
    issues.extend(import_group_issues(lines, path))
    if path.endswith("_test.go"):
        if "t.Run(" not in text:
            issues.append(f"{path} 测试文件缺少表驱动 t.Run 子测试")
        return issues

    for number, line in enumerate(lines, 1):
        columns = len(line.expandtabs(8))
        if columns > MAX_COLUMNS:
            issues.append(f"{path}:{number} 行宽 {columns} 超过 {MAX_COLUMNS} 字符")
        code = strip_line_comment(line)
        # import 路径位于字符串字面量内，需同时核对原始行；纯注释行不按引用处理。
        if BANNED.search(code) or (
            not line.strip().startswith("//") and BANNED.search(line)
        ):
            issues.append(f"{path}:{number} 禁用运行时打桩依赖 gomonkey")

    ranges = function_ranges(lines)
    for start, end in ranges:
        length = end - start + 1
        if length > MAX_FUNCTION_LINES:
            issues.append(
                f"{path}:{start} 函数 {length} 物理行超过 {MAX_FUNCTION_LINES} 行"
            )

    chinese, code_lines = comment_stats(lines)
    if code_lines:
        ratio = chinese / code_lines
        if ratio < MIN_COMMENT_RATIO:
            issues.append(
                f"{path} 简体中文有效注释 {chinese} 行／非空非注释代码 "
                f"{code_lines} 行＝{ratio:.1%} 低于 30%"
            )

    # specconst 包是具名常量的唯一集中定义点，其中的六位码不按裸字面量处理。
    if "specconst" not in path.replace("\\", "/"):
        declared = constant_declaration_lines(lines)
        inside = {n for start, end in ranges for n in range(start, end + 1)}
        for number, line in enumerate(lines, 1):
            if number not in inside or number in declared:
                continue
            if SIX_DIGIT.search(strip_line_comment(line)):
                issues.append(
                    f"{path}:{number} 函数体内出现裸六位字面量，"
                    f"须在 specconst 包内定义具名常量"
                )
    return issues


def scan_files(root: Path) -> list[Path]:
    """扫描 internal/ 与 cmd/ 下现存 Go 文件；目录或文件尚不存在时返回空列表。"""
    files: list[Path] = []
    for sub in ("internal", "cmd"):
        base = root / sub
        if base.is_dir():
            files.extend(path for path in sorted(base.rglob("*.go")) if path.is_file())
    return files


def gofmt_issues(files: list[Path]) -> list[str]:
    """用 gofmt -l 复核格式化；工具不可用时按未取得门禁证据处理，不放宽阈值。"""
    issues: list[str] = []
    production = [p for p in files if not p.name.endswith("_test.go")]
    if not production:
        return issues
    try:
        result = subprocess.run(
            ["gofmt", "-l", *[str(p) for p in production]],
            capture_output=True, text=True, check=False,
        )
    except OSError as exc:
        return [f"gofmt 工具链不可用（{type(exc).__name__}），格式化门禁未取得证据"]
    if result.returncode != 0:
        issues.append(f"gofmt 解析失败：{result.stderr.strip()}")
    elif result.stdout.strip():
        issues.append(f"gofmt 未格式化：{result.stdout.strip()}")
    return issues


def self_test() -> int:
    """用内存字符串注入反例，验证 check_source 能检出各类违规。"""
    long_line = (
        "package domain\n\n// 运行状态记录稳定引用。\nfunc Long(v string) string {\n"
        "\tx := \"" + "a" * 130 + "\"\n\treturn x + v\n}\n"
    )
    long_function = (
        "package domain\n\n// 长函数用于反例注入。\nfunc Longer(v int) {\n"
        + "\n".join("\t_ = v" for _ in range(85)) + "\n}\n"
    )
    banned = "package domain\n\nimport \"github.com/agiledragon/gomonkey/v2\"\n"
    no_chinese_comment = (
        "package domain\n\nfunc Plain(v int) int {\n\treturn v + 1\n}\n"
    )
    bare_constant = (
        "package domain\n\n// 返回码用于反例注入。\nfunc Code() int {\n"
        "\treturn 409001\n}\n"
    )
    no_table_driven = "package domain\n\nfunc TestPlain(t *testing.T) {\n}\n"
    mixed_imports = (
        "package domain\n\nimport (\n\t\"context\"\n"
        "\t\"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain\"\n\t\"fmt\"\n)\n"
    )
    reversed_imports = (
        "package domain\n\nimport (\n\t\"context\"\n\n"
        "\t\"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain\"\n\n\t\"fmt\"\n)\n"
    )
    compliant = (
        "package domain\n\n"
        "// 运行状态记录运行标识。\n"
        "type RunState struct {\n"
        "\t// 标识保存稳定引用。\n"
        "\tID string\n"
        "}\n\n"
        "// NewRunState 创建运行状态。\n"
        "func NewRunState(id string) RunState {\n"
        "\t// 返回值只携带稳定引用。\n"
        "\treturn RunState{ID: id}\n"
        "}\n"
    )
    cases = [
        ("超长行", long_line, "internal/domain/long_line.go", "行宽"),
        ("过长函数", long_function, "internal/domain/long_function.go", "物理行超过"),
        ("gomonkey", banned, "internal/domain/banned.go", "gomonkey"),
        ("缺中文注释", no_chinese_comment, "internal/domain/no_comment.go", "简体中文有效注释"),
        ("裸六位字面量", bare_constant, "internal/domain/bare_constant.go", "裸六位字面量"),
        ("缺表驱动 t.Run", no_table_driven, "internal/domain/plain_test.go", "t.Run"),
        ("import 分组混排", mixed_imports, "internal/domain/mixed_imports.go", "import 分组混排"),
        ("import 分组顺序", reversed_imports, "internal/domain/reversed_imports.go", "import 分组顺序"),
    ]
    failed = 0
    for label, text, path, keyword in cases:
        issues = check_source(text, path)
        matched = [issue for issue in issues if keyword in issue]
        if matched:
            print(f"自检：{label}反例 检出（{matched[0]}）")
        else:
            failed += 1
            print(f"自检失败：{label}反例 未被检出，返回 {issues}")
    sample = check_source(compliant, "internal/domain/compliant.go")
    if sample:
        failed += 1
        print(f"自检失败：合规样本被误报，返回 {sample}")
    else:
        print("自检：合规样本 无违规")
    if failed:
        print(f"自检未通过：{failed} 项反例或合规样本判定异常")
        return 1
    print(f"自检通过：{len(cases)} 组内存反例均被检出，阈值未放宽")
    return 0


def main() -> int:
    """执行自检或全量检查；违规与反例未检出均非零退出。"""
    parser = argparse.ArgumentParser(description="工作流引擎开发线 Go 质量静态门禁")
    parser.add_argument("--root", default=str(ROOT), help="扫描根，默认脚本所在工程根")
    parser.add_argument("--self-test", action="store_true", help="内存反例注入自检")
    args = parser.parse_args()
    if args.self_test:
        return self_test()

    root = Path(args.root).resolve()
    files = scan_files(root)
    if not files:
        print(f"未发现 {root}/internal 或 {root}/cmd 下的 Go 文件，跳过检查（不视为通过证据）")
        return 0
    issues = gofmt_issues(files)
    for path in files:
        try:
            name = path.relative_to(root).as_posix()
        except ValueError:
            name = str(path)
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            # 并行重写期间文件可能已被移除，跳过而不报错；阈值不放宽。
            continue
        issues.extend(check_source(text, name))
    for issue in issues:
        print(issue)
    print(f"检查 {len(files)} 个 Go 文件，违规 {len(issues)} 项")
    return 1 if issues else 0


if __name__ == "__main__":
    sys.exit(main())
