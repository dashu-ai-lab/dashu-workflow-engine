package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

func completeConfig() Config {
	return Config{Listen: "127.0.0.1:8443", TLSCert: "cert.pem", TLSKey: "key.pem",
		RuntimeDSN:    "postgres://runtime@db/workflow_execution",
		CheckpointDSN: "postgres://objects@db/workflow_checkpoint_objects",
		Tenant:        "tenant", Environment: "prod", WorkScope: "workflow-engine",
		CursorKey: "cursor-key", CheckpointActiveKey: "checkpoint-key", Instance: "instance-a"}
}

func TestConfigValidation(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
		want   int
	}{
		{"完整配置通过", func(*Config) {}, specconst.CodeOK},
		{"缺检查点密钥", func(c *Config) { c.CheckpointActiveKey = "" }, specconst.CodeBadRequest},
		{"缺 TLS 配置", func(c *Config) { c.TLSCert = "" }, specconst.CodeBadRequest},
		{"两库共享写账号", func(c *Config) {
			c.CheckpointDSN = "postgres://runtime@db/workflow_checkpoint_objects"
		}, specconst.CodeConflict},
		{"两库同一 DSN", func(c *Config) { c.CheckpointDSN = c.RuntimeDSN }, specconst.CodeConflict},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := completeConfig()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if tc.want == specconst.CodeOK {
				if err != nil {
					t.Fatalf("期望通过，得到 %v", err)
				}
				return
			}
			assertCoded(t, err, tc.want)
		})
	}
}

func TestAssemblyAndProbes(t *testing.T) {
	t.Run("无权威工厂拒绝启动", func(t *testing.T) {
		_, err := assemble(completeConfig(), nil)
		assertCoded(t, err, specconst.CodeAuthorityUnavailable)
	})
	t.Run("静态预检不作就绪证明", func(t *testing.T) {
		if err := CheckConfig(completeConfig()); err != nil {
			t.Fatalf("静态配置预检失败: %v", err)
		}
		assertCoded(t, CheckAssembly(completeConfig(), nil), specconst.CodeAuthorityUnavailable)
	})
	t.Run("探针不作放行证明", func(t *testing.T) {
		for _, path := range []string{"/healthz", "/readyz"} {
			recorder := httptest.NewRecorder()
			withProbes(http.NotFoundHandler()).ServeHTTP(recorder,
				httptest.NewRequest(http.MethodGet, path, nil))
			if recorder.Body.String() != "NOT_READINESS_EVIDENCE" {
				t.Fatalf("%s 探针必须注明不作就绪证明", path)
			}
		}
	})
}

func TestLayeringAndModuleName(t *testing.T) {
	t.Run("模块名归位", func(t *testing.T) {
		data, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
		if err != nil || !strings.HasPrefix(string(data), "module github.com/dashu-ai-lab/dashu-workflow-engine") ||
			strings.Contains(string(data), "dashu-ai/workflow-engine") {
			t.Fatal("模块名必须为 github.com/dashu-ai-lab/dashu-workflow-engine 且无迁移前旧名")
		}
	})
	t.Run("仓根无 Go 桥接文件", func(t *testing.T) {
		files, err := filepath.Glob(filepath.Join("..", "..", "*.go"))
		if err != nil || len(files) != 0 {
			t.Fatalf("仓根桥接文件应收敛，仍有 %v", files)
		}
	})
	t.Run("单向依赖与无环回", func(t *testing.T) {
		root := filepath.Join("..", "..", "internal")
		err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() || !strings.HasSuffix(path, ".go") {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			text := string(data)
			if strings.Contains(text, "dashu-ai/workflow-engine") ||
				strings.Contains(text, "http://127.0.0.1") {
				return errors.New("发现旧模块名或环回 HTTP 引用：" + path)
			}
			if strings.Contains(path, filepath.Join("internal", "application")) &&
				strings.Contains(text, "internal/infrastructure/") {
				return errors.New("应用层不得导入基础设施实现：" + path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("分层断言失败: %v", err)
		}
	})
}

func assertCoded(t *testing.T, err error, want int) {
	t.Helper()
	var coded specconst.CodedError
	if !errors.As(err, &coded) || coded.Code != want || coded.Message == "" {
		t.Fatalf("期望带码错误 %d 与错误描述，得到 %v", want, err)
	}
}
