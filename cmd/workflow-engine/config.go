package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	engine "dashu-ai/workflow-engine"

	"github.com/jackc/pgx/v5/pgxpool"
)

// config 刻意不提供打印或序列化接口：连接参数、游标密钥和对象密钥只能进入对应构造器。
type config struct {
	addr            string
	tls             *tls.Config
	options         engine.ServiceOptions
	runtime, object *pgxpool.Config
	activeKey       string
	checkpointKeys  map[string][]byte
}

const envPrefix = "DASHU_WORKFLOW_"

// invalid 只报告可公开字段名，不拼接解析器错误；错误可能含密码或文件内容。
func invalid(field string) error { return fmt.Errorf("配置无效：%s%s", envPrefix, field) }

// readConfig 不建立连接。证书和密钥只在本地加载，检查成功不说明依赖已就绪。
func readConfig(env func(string) string) (config, error) {
	get := func(name string) string { return env(envPrefix + name) }
	var c config
	var err error
	c.addr = get("LISTEN")
	c.tls, err = listenSecurity(c.addr, get("TLS_CERT"), get("TLS_KEY"), get("TLS_CLIENT_CA"))
	if err != nil {
		return config{}, err
	}
	c.runtime, err = poolConfig(get("RUNTIME_DSN"), "RUNTIME_DSN", 8)
	if err != nil {
		return config{}, err
	}
	c.object, err = poolConfig(get("CHECKPOINT_DSN"), "CHECKPOINT_DSN", 4)
	if err != nil {
		return config{}, err
	}
	if c.runtime.ConnConfig.User == c.object.ConnConfig.User {
		return config{}, invalid("CHECKPOINT_DSN（必须使用独立角色）")
	}
	c.options, err = readServiceOptions(get)
	if err != nil {
		return config{}, err
	}
	c.activeKey = get("CHECKPOINT_ACTIVE_KEY")
	c.checkpointKeys, err = readCheckpointKeys(c.activeKey, get("CHECKPOINT_KEYS"))
	if err != nil {
		return config{}, err
	}
	return c, nil
}

// 显式监听地址不接受省略主机或 DNS 名；非回环强制双向 TLS，不能替代对象在线验权。
func listenSecurity(addr, certPath, keyPath, clientCAPath string) (*tls.Config, error) {
	endpoint, err := netip.ParseAddrPort(addr)
	if err != nil || endpoint.Port() == 0 || endpoint.Addr().Zone() != "" {
		return nil, invalid("LISTEN")
	}
	loopback := endpoint.Addr().Unmap().IsLoopback()
	if loopback && certPath == "" && keyPath == "" && clientCAPath == "" {
		return nil, nil
	}
	if certPath == "" || keyPath == "" {
		return nil, invalid("TLS_CERT / TLS_KEY")
	}
	if !loopback && clientCAPath == "" {
		return nil, invalid("TLS_CLIENT_CA")
	}
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, invalid("TLS_CERT / TLS_KEY")
	}
	if clientCAPath == "" {
		return listenTLS(pair, nil), nil
	}
	bundle, err := os.ReadFile(clientCAPath)
	if err != nil {
		return nil, invalid("TLS_CLIENT_CA")
	}
	roots, err := parseClientCAs(bundle)
	if err != nil {
		return nil, err
	}
	return listenTLS(pair, roots), nil
}

// 仅回环保留单向 TLS；一旦显式提供客户端 CA，回环也强制双向验证。
func listenTLS(pair tls.Certificate, roots *x509.CertPool) *tls.Config {
	security := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}}
	if roots != nil {
		security.MinVersion = tls.VersionTLS13
		security.ClientAuth = tls.RequireAndVerifyClientCert
		security.ClientCAs = roots
	}
	return security
}

// 只信任部署指定的 CA，不回退到操作系统信任库，也不把客户端叶证书作为信任锚。
func parseClientCAs(bundle []byte) (*x509.CertPool, error) {
	bundle = bytes.TrimSpace(bundle)
	if len(bundle) == 0 {
		return nil, invalid("TLS_CLIENT_CA")
	}
	roots := x509.NewCertPool()
	for len(bundle) != 0 {
		block, rest := pem.Decode(bundle)
		if !bytes.HasPrefix(bundle, []byte("-----BEGIN CERTIFICATE-----")) || block == nil ||
			block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, invalid("TLS_CLIENT_CA")
		}
		ca, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !ca.BasicConstraintsValid || !ca.IsCA ||
			(ca.KeyUsage != 0 && ca.KeyUsage&x509.KeyUsageCertSign == 0) {
			return nil, invalid("TLS_CLIENT_CA")
		}
		roots.AddCert(ca)
		bundle = bytes.TrimSpace(rest)
	}
	return roots, nil
}

// 只接受明确连接配置；TCP 认证主机名，Unix 受部署的 socket 文件权限保护。
// 禁止客户端自动尝试另一个传输或身份；池大小固定为本阶段保守值。
func poolConfig(dsn, field string, maxConn int32) (*pgxpool.Config, error) {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		u.User == nil || u.User.Username() == "" || len(u.EscapedPath()) < 2 || u.Fragment != "" {
		return nil, invalid(field)
	}
	params, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, invalid(field)
	}
	for name, values := range params {
		if len(values) != 1 || !allowedPoolParam(name) {
			return nil, invalid(field)
		}
	}
	host := u.Hostname()
	if params.Has("host") {
		if u.Host != "" || !strings.HasPrefix(params.Get("host"), "/") {
			return nil, invalid(field)
		}
		host = params.Get("host")
	}
	unix := strings.HasPrefix(host, "/")
	mode := params.Get("sslmode")
	if host == "" || strings.Contains(host, ",") || (unix && mode != "disable") ||
		(!unix && mode != "verify-full") {
		return nil, invalid(field)
	}
	p, err := pgxpool.ParseConfig(dsn)
	if err != nil || len(p.ConnConfig.Fallbacks) != 0 || p.ConnConfig.Host != host ||
		p.ConnConfig.User != u.User.Username() {
		return nil, invalid(field)
	}
	if !unix {
		security := p.ConnConfig.TLSConfig
		if security == nil || security.InsecureSkipVerify || security.ServerName != host {
			return nil, invalid(field)
		}
		security.MinVersion = tls.VersionTLS12
	}
	p.ConnConfig.ConnectTimeout = 3 * time.Second
	p.MinConns, p.MinIdleConns, p.MaxConns = 0, 0, maxConn
	return p, nil
}

// allowedPoolParam 只放行连接所需参数，拒绝可能改变认证、并发或自动回退的额外选项。
func allowedPoolParam(name string) bool {
	switch name {
	case "host", "port", "sslmode", "sslrootcert", "sslcert", "sslkey":
		return true
	default:
		return false
	}
}

// 参数口径与持久队列一致；默认仅用于调度周期，不默认作用域、角色或授权。
func readServiceOptions(get func(string) string) (engine.ServiceOptions, error) {
	scope := engine.QueueScope{TenantID: get("TENANT_ID"), EnvironmentRef: get("ENVIRONMENT_REF")}
	worker := get("WORKER_REF")
	if !validRef(scope.TenantID) || !validRef(scope.EnvironmentRef) || !validRef(worker) {
		return engine.ServiceOptions{}, invalid("TENANT_ID / ENVIRONMENT_REF / WORKER_REF")
	}
	ttl, err := duration(get("LEASE_TTL"), 15*time.Second, 300*time.Millisecond, 30*time.Second)
	if err != nil || ttl%time.Microsecond != 0 {
		return engine.ServiceOptions{}, invalid("LEASE_TTL")
	}
	poll, err := duration(get("QUEUE_POLL"), 250*time.Millisecond, 10*time.Millisecond, time.Minute)
	if err != nil {
		return engine.ServiceOptions{}, invalid("QUEUE_POLL")
	}
	cursor, err := decodeKey(get("CURSOR_KEY"))
	if err != nil {
		return engine.ServiceOptions{}, invalid("CURSOR_KEY")
	}
	return engine.ServiceOptions{
		QueueScope: scope, WorkerRef: worker, LeaseTTL: ttl, QueuePoll: poll, CursorKey: cursor,
	}, nil
}

// duration 对空值取默认，非空值必须落在闭区间；拒绝解析错误以免把拼写错误当作零值。
func duration(raw string, def, min, max time.Duration) (time.Duration, error) {
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < min || d > max {
		return 0, engine.ErrInput
	}
	return d, nil
}

// validRef 限制标识字符集与长度，避免把分隔符或通配符带入作用域与角色坐标。
func validRef(s string) bool {
	return len(s) > 0 && len(s) <= 128 && strings.IndexFunc(s, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			strings.ContainsRune("_.:-", c))
	}) == -1
}

// decodeKey 要求规范的 32 字节 base64 编码；严格解码再回编码拒绝非规范填充和尾位。
func decodeKey(raw string) ([]byte, error) {
	if len(raw) != base64.StdEncoding.EncodedLen(32) {
		return nil, engine.ErrInput
	}
	key, err := base64.StdEncoding.Strict().DecodeString(raw)
	if err != nil || len(key) != 32 || base64.StdEncoding.EncodeToString(key) != raw {
		return nil, engine.ErrInput
	}
	return key, nil
}

// 版本与材料分离。历史版本允许读回，但重复版本、缺活动版本及超过仓库上限均拒绝。
func readCheckpointKeys(active, raw string) (map[string][]byte, error) {
	if !validRef(active) || len(raw) > 16*174 {
		return nil, invalid("CHECKPOINT_KEYS / CHECKPOINT_ACTIVE_KEY")
	}
	keys := make(map[string][]byte)
	for _, item := range strings.Split(raw, ",") {
		id, encoded, found := strings.Cut(item, "=")
		key, err := decodeKey(encoded)
		if !found || !validRef(id) || keys[id] != nil || len(keys) == 16 || err != nil {
			return nil, invalid("CHECKPOINT_KEYS")
		}
		keys[id] = key
	}
	if keys[active] == nil {
		return nil, invalid("CHECKPOINT_ACTIVE_KEY")
	}
	return keys, nil
}
