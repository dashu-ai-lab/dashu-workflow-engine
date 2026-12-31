// Package domain 的 fence.go 固定小事务加锁顺序与写后确认边界。
package domain

import "errors"

// LockOrder 是固定的加锁顺序：尝试 → 决定 → 运行，禁止先锁运行父行。
var LockOrder = []string{"attempt", "decision", "run"}

// ValidateLockOrder 拒绝加锁顺序倒置，不引入分布式提交或中央业务账本。
func ValidateLockOrder(order []string) error {
	if len(order) != len(LockOrder) {
		return errors.New("加锁顺序必须完整覆盖尝试、决定与运行")
	}
	for index, step := range LockOrder {
		if order[index] != step {
			return errors.New("加锁顺序倒置或缺失：" + step)
		}
	}
	return nil
}

// WriteAfterConfirm 要求写后确认从主库读取，不从滞后副本领取。
func WriteAfterConfirm(source string) bool { return source == "primary" }

// CanonicalDigestFence 统一摘要形态，禁止以旧版本补造回执。
func CanonicalDigestFence(digest string) error { return ValidateDigest(digest) }

// 本文件开发线复核口径（WEHA-06／D12，不改变代码行为）：
// 提交时锁后复核租约所有者、纪元与取消条件
