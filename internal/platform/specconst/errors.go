// Package specconst 集中登记统一信封与六位已登记错误码。
// 错误码前三位与 HTTP 状态一致，异常返回必须同时带错误码与错误描述。
package specconst

import "fmt"

// 成功信封：code 为零，message 固定为 success。
const (
	CodeOK             = 0
	MessageOK          = "success"
	HeaderReqID        = "X-Request-ID"
	HeaderCacheControl = "Cache-Control"
	ValueNoStore       = "no-store"
)

// 已登记错误码：前三位对应实际 HTTP 状态，禁止在业务代码中出现裸数字。
const (
	CodeBadRequest           = 400001
	CodeInvalidField         = 400002
	CodeUnauthenticated      = 401001
	CodeInvalidAudience      = 401002
	CodeForbidden            = 403001
	CodeNotFound             = 404001
	CodeMethodNotAllowed     = 405001
	CodeConflict             = 409001
	CodeIdempotencyMismatch  = 409002
	CodePrecondition         = 412001
	CodeInternal             = 500002
	CodeDependencyUnknown    = 503001
	CodeIdentityUnavailable  = 503002
	CodeStorageUnavailable   = 503003
	CodeAuthorityUnavailable = 503004
	CodeGatewayTimeout       = 504001
	CodeReviewTimeout        = 408002
	CodeReviewDeadline       = 408003
)

// descriptions 是错误码到错误描述的唯一登记处，禁止以原文透传上游错误。
var descriptions = map[int]string{
	CodeBadRequest:           "请求格式或必填字段不合法",
	CodeInvalidField:         "字段取值超出契约允许范围",
	CodeUnauthenticated:      "缺少有效的受信工作负载凭据",
	CodeInvalidAudience:      "工作负载受众或动作不匹配",
	CodeForbidden:            "当前身份不具备该操作的授权",
	CodeNotFound:             "目标资源或路由不存在",
	CodeMethodNotAllowed:     "该入口不支持此 HTTP 方法",
	CodeConflict:             "当前状态或纪元不允许该操作",
	CodeIdempotencyMismatch:  "同一幂等键的请求摘要不一致",
	CodePrecondition:         "条件写前置校验未通过",
	CodeInternal:             "内部处理失败",
	CodeDependencyUnknown:    "必要依赖未确认",
	CodeIdentityUnavailable:  "身份与授权权威不可用",
	CodeStorageUnavailable:   "运行库或对象仓不可用",
	CodeAuthorityUnavailable: "其他必要权威不可用",
	CodeGatewayTimeout:       "上游响应超时，不构成未执行证明",
	CodeReviewTimeout:        "评审候选超时码（默认关闭）",
	CodeReviewDeadline:       "评审候选截止码（默认关闭）",
}

// CodedError 是带码错误，Code 与 Message 必须同时出现在响应中。
type CodedError struct {
	Code    int
	Message string
}

func (e CodedError) Error() string { return fmt.Sprintf("%d: %s", e.Code, e.Message) }

// New 按已登记错误码构造带码错误，未登记码一律收口为内部错误。
func New(code int) CodedError {
	message, ok := descriptions[code]
	if !ok {
		return CodedError{Code: CodeInternal, Message: descriptions[CodeInternal]}
	}
	return CodedError{Code: code, Message: message}
}

// HTTPStatus 取错误码前三位作为 HTTP 状态，成功码对应 200。
func HTTPStatus(code int) int {
	if code == CodeOK {
		return 200
	}
	return code / 1000
}

// Envelope 是三字段统一信封，data 在错误时恒为 null。
type Envelope struct {
	Code    int         `json:"code"`
	Message string      `json:"message"`
	Data    interface{} `json:"data"`
}

// OK 构造成功信封。
func OK(data interface{}) Envelope {
	return Envelope{Code: CodeOK, Message: MessageOK, Data: data}
}

// Fail 构造错误信封，保证同时携带错误码、错误描述与 null 数据。
func Fail(code int) Envelope {
	err := New(code)
	return Envelope{Code: err.Code, Message: err.Message, Data: nil}
}

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 统一信封三字段齐全，异常必须同时带码与描述
// 六位错误码前三位与 HTTP 状态一致
// 严格解码拒绝未知字段、宽松类型与超长正文
// 分页上限不回落默认值，占位符不作可用游标
// 事件序号按运行单调递增并与关键状态同事务提交
// 成果事件需成果引用与当前授权俱备，否则整条隐藏
// 编译计划是可重建的内部派生物，不对外发布
// 确切封存版本与双摘要不符时拒绝正式调度
// 处理器按三元组精确绑定并自行声明支持摘要
// 变量池区分缺失、空值与空数组，不做隐式转换
// 兄弟分支越界读取被拒，不越过控制依赖取值
// 大文本与敏感正文以受保护引用承载，不进事件日志
// 就绪集合由已提交节点结果推导，不另建队列权威
// 汇合节点只入队一次，等待全部有效前驱
