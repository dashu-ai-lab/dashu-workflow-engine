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

// hasChinese 识别含汉字的注释候选，不能自动判定简体用字或说明性内容是否有效。
func hasChinese(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

// sourceCommentCounts 只统计语法树中的真实注释，同一物理行去重。
// 字符串、日志和源码位置指令不能污染统计；有效性仍由逐条评审确认。
func sourceCommentCounts(t *testing.T, path string, src []byte) (int, int) {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	lines := map[int]bool{}
	for _, group := range file.Comments {
		for _, c := range group.List {
			if strings.HasPrefix(c.Text, "//go:") || strings.HasPrefix(c.Text, "//line ") ||
				strings.HasPrefix(c.Text, "/*line ") {
				continue
			}
			start := fset.PositionFor(c.Pos(), false).Line
			for offset, line := range strings.Split(c.Text, "\n") {
				if hasChinese(line) {
					lines[start+offset] = true
				}
			}
		}
	}
	nonempty := 0
	for _, line := range strings.Split(string(src), "\n") {
		if strings.TrimSpace(line) != "" {
			nonempty++
		}
	}
	return len(lines), nonempty
}

// countCommentCandidates 统计各生产文件的含中文注释候选，不把候选数当作有效评审数。
func countCommentCandidates(t *testing.T, files []string) (int, int) {
	t.Helper()
	var candidates, nonempty int
	for _, path := range files {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		c, n := sourceCommentCounts(t, path, src)
		candidates += c
		nonempty += n
	}
	return candidates, nonempty
}

// TestChineseCommentRatio 只输出可复验的含汉字注释候选比例，而非有效注释签核结果。
func TestChineseCommentRatio(t *testing.T) {
	files := sourceQualityFiles(t, false)
	candidates, nonempty := countCommentCandidates(t, files)
	if nonempty == 0 || candidates < 0 || candidates > nonempty {
		t.Fatalf("注释统计口径异常：候选 %d / 非空 %d", candidates, nonempty)
	}
	ratio := float64(candidates) / float64(nonempty) * 100
	t.Logf("中文注释候选：生产文件 %d，候选 %d / 非空 %d = %.2f%%",
		len(files), candidates, nonempty, ratio)
	t.Log("30% 门禁需逐条有效性评审，未达不宣称通过")
}

func TestSourceCommentCounts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		source   string
		comments int
		nonempty int
	}{
		{"排除字符串与日志", "package p\nvar a = `// 中文\n/* 中文 */`\n", 0, 3},
		{"同行去重", "package p\n/* 甲 */ var a = 1 // 乙\n", 1, 2},
		{"多行块注释", "package p\n/* 中文\n\n解释\n*/\n", 2, 4},
		{"实际行号不受指令影响", "package p\n//line 文件.go:100\n// 中文\n// 中文\n", 2, 4},
		{"仅英文不计", "package p\n// English\nvar a = 1\n", 0, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, n := sourceCommentCounts(t, "sample.go", []byte(tc.source))
			if c != tc.comments || n != tc.nonempty {
				t.Fatalf("候选/非空 %d/%d，期望 %d/%d", c, n, tc.comments, tc.nonempty)
			}
		})
	}
}
