package httpapi

import (
	"errors"
	"net/http"
	"time"

	"dashu-ai/workflow-engine/internal/adapter/httpwire"
	"dashu-ai/workflow-engine/internal/application"
)

// commandKey 保留引擎命令的幂等键约束；空或多值不会进入应用层。
func commandKey(r *http.Request) (string, error) {
	if _, err := httpwire.Query(r); err != nil {
		return "", err
	}
	h := r.Header.Values("Idempotency-Key")
	if len(h) == 0 {
		return "", httpwire.ErrRequired
	}
	if len(h) != 1 || !isRef(h[0]) {
		return "", ErrInput
	}
	return h[0], nil
}

// sendReceipt 用持久回执 ID 生成内部查询地址，不采用请求提供的跳转位置。
func sendReceipt(w http.ResponseWriter, status int, opID string, receipt any) {
	w.Header().Set("Location", operationPath+opID)
	writeSuccess(w, status, receipt)
}

// problem 只映射公开稳定的状态、数字码和固定说明；不公开 SQL、上游原文或正文。
type problem struct {
	status int
	code   int
	err    error
}

// publicProblem 将引擎错误映射到既有 API 契约。未知错误按存储不可用处理，不透传细节。
func publicProblem(err error) problem {
	switch {
	case errors.Is(err, httpwire.ErrContent):
		return problem{400, 400001, httpwire.ErrContent}
	case errors.Is(err, httpwire.ErrRequired):
		return problem{400, 400002, httpwire.ErrRequired}
	case errors.Is(err, httpwire.ErrQuery):
		return problem{400, 400002, httpwire.ErrQuery}
	case errors.Is(err, ErrInput), errors.Is(err, ErrDefinition):
		return problem{400, 400003, ErrInput}
	case errors.Is(err, ErrAuthenticationExpired):
		return problem{401, 401002, ErrAuthenticationExpired}
	case errors.Is(err, ErrAuthentication):
		return problem{401, 401001, ErrAuthentication}
	case errors.Is(err, ErrPermission):
		return problem{403, 403001, ErrPermission}
	case errors.Is(err, ErrNotFound):
		return problem{404, 404001, ErrNotFound}
	case errors.Is(err, ErrIdempotency):
		return problem{409, 409002, ErrIdempotency}
	case errors.Is(err, ErrConflict), errors.Is(err, ErrSnapshot), errors.Is(err, ErrUnknown):
		return problem{409, 409001, ErrConflict}
	case errors.Is(err, ErrAuthorityUnavailable):
		return problem{503, 503002, ErrAuthorityUnavailable}
	case errors.Is(err, application.ErrDependencyUnavailable):
		return problem{503, 503003, application.ErrDependencyUnavailable}
	case errors.Is(err, ErrCapacity):
		return problem{503, 503004, ErrCapacity}
	default:
		return problem{503, 503001, ErrStoreUnavailable}
	}
}

// SafeError 保留宿主原有的错误归类，防止后台调度把底层错误原文写入日志。
func SafeError(err error) error { return publicProblem(err).err }

// 认证失败才附带挑战头；已认证但权限不足时，避免将其误报成重新认证请求。
func writeProblem(w http.ResponseWriter, err error) {
	p := publicProblem(err)
	if p.status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	httpwire.WriteEnvelope(w, p.status, p.code, p.err.Error(), nil)
}

// 保留持久时间戳的纳秒精度，统一以 UTC 输出。
func utcText(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
