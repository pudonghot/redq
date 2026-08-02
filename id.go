package redq

import (
	"github.com/pudonghot/redq/internal/util"
)

// IDGenerator 定义任务 ID 生成函数，业务可以注入自己的 ID 策略。
type IDGenerator func() (string, error)

// NewUUID 生成 UUIDv7 字符串，作为默认任务 ID。
func NewUUID() (string, error) {
	return util.NewUUID()
}
