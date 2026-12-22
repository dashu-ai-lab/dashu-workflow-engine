package workflowengine

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestLayerDependencies(t *testing.T) {
	const module = "kaiwu-ai/workflow-engine"
	const domain = module + "/internal/domain"
	const app = module + "/internal/application"
	const wire = module + "/internal/adapter/httpwire"

	// 只校验手写生产包的直接依赖；根包是装配入口，不受此表限制。
	for _, tc := range []struct {
		dir      string
		allowed  []string
		external bool
		netHTTP  bool
	}{
		{"internal/domain", nil, false, false},
		{"internal/application", []string{domain}, false, false},
		{"internal/adapter/httpwire", []string{domain}, false, true},
		{"internal/adapter/httpapi", []string{domain, app, wire}, false, true},
		{"internal/infrastructure/postgres", []string{domain, app}, true, false},
		{"internal/infrastructure/definitionhttp", []string{domain, app}, false, true},
		{"internal/infrastructure/governancehttp", []string{domain, app}, false, true},
	} {
		t.Run(tc.dir, func(t *testing.T) {
			files, err := os.ReadDir(tc.dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range files {
				name := entry.Name()
				production := strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go")
				if entry.IsDir() || !production {
					continue
				}
				src := filepath.Join(tc.dir, name)
				paths := productionImports(t, src)
				for _, path := range paths {
					if !permitsLayerImport(path, module, tc.allowed, tc.external, tc.netHTTP) {
						t.Errorf("%s 不应直接依赖 %s", src, path)
					}
				}
			}
		})
	}
}

// 仅读 import 声明；不加载依赖、不发起构建，也不依赖可用数据库。
func productionImports(t *testing.T, path string) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(file.Imports))
	for _, item := range file.Imports {
		value, err := strconv.Unquote(item.Path.Value)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, value)
	}
	return out
}

// 不允许内层依赖 HTTP 或 SQL；第三方依赖目前仅允许 PostgreSQL 适配器使用已锁定的驱动。
func permitsLayerImport(path, module string, allowed []string, external, netHTTP bool) bool {
	if path == module || strings.HasPrefix(path, module+"/") {
		for _, candidate := range allowed {
			if candidate == path {
				return true
			}
		}
		return false
	}
	if path == "database/sql" || strings.HasPrefix(path, "database/sql/") {
		return false
	}
	if path == "net/http" || strings.HasPrefix(path, "net/http/") {
		return netHTTP
	}
	first, _, _ := strings.Cut(path, "/")
	if strings.Contains(first, ".") {
		const driver = "github.com/jackc/pgx/v5"
		return external && (path == driver || strings.HasPrefix(path, driver+"/"))
	}
	return true
}
