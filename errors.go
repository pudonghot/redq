package redq

import (
	"errors"
	"fmt"
)

var (
	// ErrStaleMessage 表示当前 Consumer 已不再拥有这条 pending 消息，框架会跳过本次 ack/retry/DLQ 状态写入。
	ErrStaleMessage = errors.New("redq: stale stream message")
	// ErrMissingPayload 表示 Stream 消息存在，但 payload hash 中已找不到对应任务内容。
	ErrMissingPayload = errors.New("redq: task payload missing")
)

// ValidationError 表示配置或任务参数校验失败。
type ValidationError struct {
	Field  string
	Reason string
}

func (e ValidationError) Error() string {
	if e.Field == "" {
		return fmt.Sprintf("redq: invalid value: %s", e.Reason)
	}
	return fmt.Sprintf("redq: invalid %s: %s", e.Field, e.Reason)
}
