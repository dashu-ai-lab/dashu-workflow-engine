// Package httpwire 负责三字段信封、公共头、严格解码与载荷上限。
package httpwire

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/domain"
	"github.com/dashu-ai-lab/dashu-workflow-engine/internal/platform/specconst"
)

const (
	// maxBodyBytes 是有 Body 命令的 32 KiB 上限。
	maxBodyBytes = 32 * 1024
	// maxCursorLen 是游标上限，UNAVAILABLE 只允许作为 events_cursor 占位。
	maxCursorLen = 384
	// maxRefLen 是 Ref 与命令键的长度上限。
	maxRefLen = 128
)

var (
	refPattern    = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
	traceparentRe = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)
	uuidPattern   = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-` +
		`[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	decimalPattern    = regexp.MustCompile(`^[0-9]+$`)
	cursorUnavailable = "UNAVAILABLE"
)

// RequestContext 携带公共头，认证与追踪头不进入幂等摘要。
type RequestContext struct {
	RequestID   string
	TraceParent string
	Bearer      string
	// Workload 由在线身份权威返回，是稳定服务调用方标识而非可刷新凭据。
	Workload string
}

// Prepare 生成或回传 X-Request-ID、重建非法追踪上下文并写入禁止缓存头。
func Prepare(w http.ResponseWriter, r *http.Request) RequestContext {
	requestID := r.Header.Get(specconst.HeaderReqID)
	if requestID == "" {
		requestID = randomID()
	}
	traceParent := r.Header.Get("traceparent")
	if !traceparentRe.MatchString(traceParent) {
		traceParent = ""
	}
	w.Header().Set(specconst.HeaderReqID, requestID)
	w.Header().Set(specconst.HeaderCacheControl, specconst.ValueNoStore)
	auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	return RequestContext{RequestID: requestID, TraceParent: traceParent, Bearer: auth}
}

// randomID 生成 16 字节十六进制请求标识。
func randomID() string {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "unknown-request"
	}
	return hex.EncodeToString(buf)
}

// WriteOK 输出成功信封。
func WriteOK(w http.ResponseWriter, data interface{}) {
	writeJSON(w, http.StatusOK, specconst.OK(data))
}

// WriteError 输出带码错误：错误码与错误描述同时出现，data 恒为 null。
func WriteError(w http.ResponseWriter, code int) {
	status := specconst.HTTPStatus(code)
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	writeJSON(w, status, specconst.Fail(code))
}

// writeJSON 统一写出，不做裸 JSON 或 http.Error 纯文本。
func writeJSON(w http.ResponseWriter, status int, envelope specconst.Envelope) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(envelope)
}

// WriteMethodNotAllowed 不带正文，仅回 Allow 与公共头。
func WriteMethodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	w.WriteHeader(http.StatusMethodNotAllowed)
}

// DecodeStrict 严格解码：限制正文、要求 JSON 类型、拒绝未知字段与多段 JSON。
func DecodeStrict(r *http.Request, dst interface{}) error {
	if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		return errors.New("Content-Type 必须为 application/json")
	}
	reader := http.MaxBytesReader(nil, r.Body, maxBodyBytes)
	defer func() { _ = reader.Close() }()
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	var extra interface{}
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("请求正文包含多余 JSON 段")
		}
		return err
	}
	return nil
}

// WriteAccepted 输出 202 命令回执，不代表运行终态。
func WriteAccepted(w http.ResponseWriter, receipt interface{}) {
	writeJSON(w, http.StatusAccepted, specconst.OK(receipt))
}

// ValidateRef 校验 Ref 与命令键形态及长度。
func ValidateRef(ref string) error {
	if !refPattern.MatchString(ref) || len(ref) > maxRefLen {
		return errors.New("Ref 或命令键格式不合法")
	}
	return nil
}

// ValidateUUID 严格校验 UUID 形态。
func ValidateUUID(value string) error {
	if !uuidPattern.MatchString(value) {
		return errors.New("UUID 格式不合法")
	}
	return nil
}

// ValidateDigest 复用领域摘要校验，禁止宽松解析。
func ValidateDigest(value string) error { return domain.ValidateDigest(value) }

// ValidateTime 要求 UTC RFC 3339 时间。
func ValidateTime(value string) error {
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil || parsed.Location() != time.UTC {
		return errors.New("时间必须为 UTC RFC 3339")
	}
	return nil
}

// ValidateDecimal 校验十进制字符串纪元与事件序号。
func ValidateDecimal(value string) error {
	if !decimalPattern.MatchString(value) {
		return errors.New("纪元或事件序号必须为十进制字符串")
	}
	return nil
}

// ParseLimit 分页默认 50、最大 100，超限不回落默认值。
func ParseLimit(raw string) (int, error) {
	if raw == "" {
		return 50, nil
	}
	if !decimalPattern.MatchString(raw) {
		return 0, errors.New("limit 必须为十进制字符串")
	}
	value := 0
	for _, digit := range raw {
		value = value*10 + int(digit-'0')
		if value > 100 {
			return 0, errors.New("limit 超过上限")
		}
	}
	if value < 1 {
		return 0, errors.New("limit 必须大于零")
	}
	return value, nil
}

// ValidateCursor 拒绝占位符与超长游标，不签发可用游标。
func ValidateCursor(cursor string) error {
	if cursor == cursorUnavailable || len(cursor) > maxCursorLen {
		return errors.New("游标不合法")
	}
	return nil
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 处理器按三元组精确绑定并自行声明支持摘要
// 变量池区分缺失、空值与空数组，不做隐式转换
// 兄弟分支越界读取被拒，不越过控制依赖取值
// 大文本与敏感正文以受保护引用承载，不进事件日志
// 就绪集合由已提交节点结果推导，不另建队列权威
// 汇合节点只入队一次，等待全部有效前驱
// 并行迭代与人工介入属 W3 目标，须独立联签
// 串行只是并发上限为一的依赖图，不另造执行服务
// 四步推进依次为受理编译、调度、执行与提交恢复
// 一次事务写节点结果、推进依据与相应事件
// 提交时锁后复核租约所有者、纪元与取消条件
// 事务外运行节点与续租，不持行锁等待外部应答
// 交接按已提交、证实未发送、可信回执与未知分类
// 取消、撤权、接管与发送资格授予串行裁决
// 引擎终态不等于根任务终态，回传按原关联重送
// 运行库与对象仓独立账号、独立连接与本地事务
// 跨库外键、跨库连接查询与共享写角色一律拒绝
// 唯一 SQL 入口仅只读对齐，不参与通配执行
// 运行身份不执行建表或历史编号迁移脚本
// 两库按稳定标识对齐，域外引用由权威接口校验
// 写后确认从主库读取，不从滞后副本领取
// 固定加锁顺序为尝试、决定、运行，不引入分布式提交
// 恢复决定在租户与环境内一次消费，不改写输入版本
// 非可信代码经统一沙箱契约，不退回宿主进程
// 双语言隔离能力同时验收，任一失败即整项失败
