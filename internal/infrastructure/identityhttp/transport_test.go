package identityhttp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

func TestInvalidPeerConfiguration(t *testing.T) {
	pki := makePKI(t)
	for _, origin := range []string{"", "http://example.test", "https://example.test/path",
		"https://example.test?x=1", "https://example.test?", "https://user@example.test",
		"https://example.test#", "https://example.test/%2f", "https:///path"} {
		if _, err := New(origin, pki.roots, pki.client, "gateway-mcp"); !errors.Is(err, ErrInput) {
			t.Fatal("接受了不固定的 HTTPS 源")
		}
	}
	for _, tc := range []struct {
		roots    *x509.CertPool
		cert     tls.Certificate
		audience string
	}{
		{nil, pki.client, "gateway-mcp"},
		{pki.roots, tls.Certificate{}, "gateway-mcp"},
		{pki.roots, pki.client, ""},
	} {
		if _, err := New("https://example.test", tc.roots, tc.cert, tc.audience); !errors.Is(err, ErrInput) {
			t.Fatal("接受了缺失信任材料或受众的配置")
		}
	}
}

func TestTLSFailsClosed(t *testing.T) {
	pki, other := makePKI(t), makePKI(t)
	for _, tc := range []struct {
		name       string
		roots      *x509.CertPool
		cert       tls.Certificate
		maxVersion uint16
	}{
		{"错信任根", other.roots, pki.client, tls.VersionTLS13},
		{"错客户端证书", pki.roots, other.client, tls.VersionTLS13},
		{"拒绝 TLS 1.2", pki.roots, pki.client, tls.VersionTLS12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			s := startTLS(t, pki, tc.maxVersion, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
			})
			c, err := New(s.URL, tc.roots, tc.cert, "gateway-mcp")
			if err != nil {
				t.Fatal(err)
			}
			defer c.CloseIdleConnections()
			err = invokeStage(c, sampleIntent(), false)
			if !errors.Is(err, ErrUnavailable) || calls.Load() != 0 {
				t.Fatal("握手失败未阻断请求")
			}
		})
	}
}

func TestServerNameMismatch(t *testing.T) {
	pki := makePKI(t)
	var calls atomic.Int32
	s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) { calls.Add(1) })
	// 服务器叶证书仅证明 IP，不证明 localhost。即使信任根正确也必须拒绝。
	c := testClient(t, strings.Replace(s.URL, "127.0.0.1", "localhost", 1), pki)
	if err := invokeStage(c, sampleIntent(), false); !errors.Is(err, ErrUnavailable) || calls.Load() != 0 {
		t.Fatal("服务名称错绑未阻断请求")
	}
}

func TestNoRedirectOrRetry(t *testing.T) {
	pki := makePKI(t)
	var received atomic.Int32
	target := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) { received.Add(1) })
	for _, tc := range []struct {
		name string
		send func(http.ResponseWriter, *http.Request)
	}{
		{"跨源跳转", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", target.URL+"/collect")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}},
		{"同源跳转", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "/collect")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}},
		{"受理后断开", func(w http.ResponseWriter, r *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error("测试连接无法断开")
				return
			}
			_ = conn.Close()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path == "/collect" {
					return
				}
				tc.send(w, r)
			})
			c := testClient(t, s.URL, pki)
			for _, exchange := range []bool{false, true} {
				if err := invokeStage(c, sampleIntent(), exchange); !errors.Is(err, ErrUnavailable) {
					t.Fatalf("未知结果未拒绝：%v", err)
				}
			}
			if calls.Load() != 2 || received.Load() != 0 {
				t.Fatal("发生自动重试或携带身份重定向")
			}
		})
	}
}

func TestCancelledBeforePost(t *testing.T) {
	pki := makePKI(t)
	var calls atomic.Int32
	s := startTLS(t, pki, tls.VersionTLS13, func(w http.ResponseWriter, r *http.Request) { calls.Add(1) })
	c := testClient(t, s.URL, pki)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Issue(ctx, sampleIssue(sampleIntent()), issueToken); !errors.Is(err, ErrUnavailable) {
		t.Fatal("取消后仍接受签发")
	}
	if _, err := c.Exchange(ctx, sampleExchange(sampleIntent()), exchangeToken); !errors.Is(err, ErrUnavailable) {
		t.Fatal("取消后仍接受兑换")
	}
	if calls.Load() != 0 {
		t.Fatal("取消后仍访问远端")
	}
}
