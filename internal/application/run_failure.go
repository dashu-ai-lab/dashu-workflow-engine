package application

import (
	"context"
	"errors"
)

// RunFailureCode 引用平台错误码登记表，仅用于持久化可确认的异步失败事实。
// 排队及等待截止由各自的持久事务确认；上下文取消和未知副作用不经此路径收口。
type RunFailureCode int

const (
	failureInvalidInput  RunFailureCode = 400003
	failureDenied        RunFailureCode = 403001
	failureVersionAbsent RunFailureCode = 404002
	failureConflict      RunFailureCode = 409001
	FailureInternal      RunFailureCode = 500001
	failureStore         RunFailureCode = 503001
	failureAuthority     RunFailureCode = 503002
	failureDependency    RunFailureCode = 503003
	failureCapacity      RunFailureCode = 503004
)

// Valid 限制普通失败写入仅可使用已登记的分类，不接受任意上游错误号。
func (c RunFailureCode) Valid() bool {
	switch c {
	case failureInvalidInput, failureDenied, failureVersionAbsent, failureConflict, FailureInternal,
		failureStore, failureAuthority, failureDependency, failureCapacity:
		return true
	default:
		return false
	}
}

// safeSourceFailure 在读侧保留可确认事实；未知来源错误不泄露原文，也不伪装为快照冲突。
func safeSourceFailure(err error) error {
	for _, known := range []error{context.Canceled, context.DeadlineExceeded, ErrPermission, ErrVersionMissing,
		ErrSnapshot, ErrConflict, ErrDefinition, ErrInput, ErrAuthorityUnavailable, ErrStoreUnavailable,
		ErrCapacity} {
		if errors.Is(err, known) {
			return known
		}
	}
	return ErrDependencyUnavailable
}

// runFailureCode 仅从类型化错误映射公开事实，日志、远端返回值和请求正文不能决定线上的错误码。
func runFailureCode(err error) RunFailureCode {
	switch {
	case errors.Is(err, ErrPermission):
		return failureDenied
	case errors.Is(err, ErrVersionMissing):
		return failureVersionAbsent
	case errors.Is(err, ErrSnapshot), errors.Is(err, ErrConflict):
		return failureConflict
	case errors.Is(err, ErrInput), errors.Is(err, ErrDefinition):
		return failureInvalidInput
	case errors.Is(err, ErrAuthorityUnavailable):
		return failureAuthority
	case errors.Is(err, ErrDependencyUnavailable), errors.Is(err, context.DeadlineExceeded):
		return failureDependency
	case errors.Is(err, ErrStoreUnavailable):
		return failureStore
	case errors.Is(err, ErrCapacity):
		return failureCapacity
	default:
		return FailureInternal
	}
}
