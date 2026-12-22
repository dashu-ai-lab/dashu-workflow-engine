package workflowengine

import (
	"bytes"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode"
)

// sourceQualityFiles 枚举手写 Go 源文件，排除测试与 OpenSpec/第三方目录。
// 注释门禁只统计生产文件；格式与宽度门禁覆盖生产与测试文件。
func sourceQualityFiles(t *testing.T, includeTests bool) []string {
	t.Helper()
	var out []string
	err := filepath.Walk(".", func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		name := info.Name()
		if info.IsDir() {
			if path != "." && (name == ".git" || name == "openspec" || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") {
			return nil
		}
		if !includeTests && strings.HasSuffix(name, "_test.go") {
			return nil
		}
		out = append(out, path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) == 0 {
		t.Fatal("未找到任何 Go 源文件")
	}
	return out
}

// TestSourceFormat 校验所有手写 Go 文件均为 gofmt 规范格式。
func TestSourceFormat(t *testing.T) {
	for _, path := range sourceQualityFiles(t, true) {
		t.Run(path, func(t *testing.T) {
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			want, err := format.Source(src)
			if err != nil {
				t.Fatalf("无法解析：%v", err)
			}
			if !bytes.Equal(src, want) {
				t.Errorf("%s 不是 gofmt 格式", path)
			}
		})
	}
}

// displayWidth 计算显示列：制表符按 8 列对齐，东亚全角/宽字符占 2 列。
// 不能按 UTF-8 字节数统计，否则中文注释会被误判为超宽。
func displayWidth(line string) int {
	width := 0
	for _, r := range line {
		if r == '\t' {
			width += 8 - width%8
			continue
		}
		fullwidth := r >= 0xff00 && r <= 0xffef
		if unicode.Is(unicode.Han, r) || unicode.In(r, unicode.Hiragana, unicode.Katakana,
			unicode.Hangul) || fullwidth {
			width += 2
		} else {
			width++
		}
	}
	return width
}

// TestSourceLineWidth 校验显示列不超过 120。
func TestSourceLineWidth(t *testing.T) {
	const limit = 120
	for _, path := range sourceQualityFiles(t, true) {
		t.Run(path, func(t *testing.T) {
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for i, line := range strings.Split(string(src), "\n") {
				if width := displayWidth(line); width > limit {
					t.Errorf("%s:%d 显示列 %d 超过 %d", path, i+1, width, limit)
				}
			}
		})
	}
}

// TestSourceFunctionLength 校验每个函数体不超过 80 个物理行。
func TestSourceFunctionLength(t *testing.T) {
	const limit = 80
	fset := token.NewFileSet()
	for _, path := range sourceQualityFiles(t, false) {
		t.Run(path, func(t *testing.T) {
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				lines := fset.Position(fn.Body.Rbrace).Line - fset.Position(fn.Body.Lbrace).Line + 1
				if lines > limit {
					t.Errorf("%s:%d %s 函数体 %d 行超过 %d", path,
						fset.Position(fn.Pos()).Line, fn.Name.Name, lines, limit)
				}
			}
		})
	}
}

// hasChinese 判断注释是否含简体中文汉字；标识符、标准术语和工具指令不计入有效注释。
func hasChinese(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

// countEffectiveComments 按「同一物理行只计一次、日志不计、非空行作分母」口径统计。
// 返回有效中文注释行数与非空生产行数；30% 门禁由调用方按评审证据判定，不在单测中宣称通过。
func countEffectiveComments(t *testing.T, files []string) (int, int) {
	t.Helper()
	var effective, nonempty int
	for _, path := range files {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		inBlock := false
		for _, line := range strings.Split(string(src), "\n") {
			text := strings.TrimSpace(line)
			if text == "" {
				continue
			}
			nonempty++
			counted := false
			switch {
			case inBlock:
				counted = hasChinese(text)
				if strings.Contains(text, "*/") {
					inBlock = false
				}
			case strings.HasPrefix(text, "/*"):
				counted = hasChinese(text)
				if !strings.Contains(text, "*/") {
					inBlock = true
				}
			case strings.HasPrefix(text, "//"):
				counted = hasChinese(text)
			default:
				if idx := strings.Index(line, "//"); idx >= 0 {
					counted = hasChinese(line[idx+2:])
				}
			}
			if counted {
				effective++
			}
		}
	}
	return effective, nonempty
}

// TestChineseCommentRatio 输出生产 Go 的有效中文注释统计口径与实测值。
// 该门禁依赖逐条有效性评审，未达 30% 前不宣称通过，仅提供可复验统计证据。
func TestChineseCommentRatio(t *testing.T) {
	files := sourceQualityFiles(t, false)
	effective, nonempty := countEffectiveComments(t, files)
	if nonempty == 0 || effective < 0 || effective > nonempty {
		t.Fatalf("注释统计口径异常：有效 %d / 非空 %d", effective, nonempty)
	}
	ratio := float64(effective) / float64(nonempty) * 100
	t.Logf("有效中文注释口径：生产文件 %d，有效 %d / 非空 %d = %.2f%%",
		len(files), effective, nonempty, ratio)
	t.Log("30% 门禁需逐条有效性评审，未达不宣称通过")
}
