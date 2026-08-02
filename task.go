package redq

import (
	"time"
)

const DefaultMaxAttempts = 3

// Task 表示一个延迟任务，是 Producer 写入和 Handler 消费的基本单位。
// 业务侧应使用 ID、IdempotencyKey 或 payload 中的业务主键实现幂等。
type Task struct {
	ID             string            // 任务唯一 ID；为空时 Producer 使用默认 IDGenerator 生成 UUIDv7。
	Queue          string            // 队列名；为空时使用 Producer/Consumer 配置中的默认队列。
	Payload        []byte            // 业务 payload；框架只负责存储和透传。
	RunAt          time.Time         // 期望投递时间；为空时按当前时间立即调度。
	MaxAttempts    int               // 最大尝试次数；小于等于 0 时使用默认值。
	Attempt        int               // 当前已尝试次数；由框架在 retry/DLQ 路径维护。
	IdempotencyKey string            // 业务幂等 key；仅作为元数据透传，不参与框架内部分片选择。
	Metadata       map[string]string // 透传元数据，可放 trace、tenant 等轻量字段。
	LastError      string            // 最近一次 Handler 错误；由框架在失败路径维护。
}

// EffectiveMaxAttempts 返回任务实际使用的最大尝试次数。
func (t Task) EffectiveMaxAttempts() int {
	if t.MaxAttempts <= 0 {
		return DefaultMaxAttempts
	}
	return t.MaxAttempts
}

// Validate 校验任务是否具备入队所需的最小字段。
func (t Task) Validate() error {
	if err := ValidateQueueName(t.Queue); err != nil {
		return err
	}
	if len(t.Payload) == 0 {
		return ValidationError{Field: "payload", Reason: "must not be empty"}
	}
	if t.MaxAttempts < 0 {
		return ValidationError{Field: "max_attempts", Reason: "must be greater than or equal to 0"}
	}
	if t.Attempt < 0 {
		return ValidationError{Field: "attempt", Reason: "must be greater than or equal to 0"}
	}
	return nil
}

// EnqueueResult 表示 Producer 入队结果。
type EnqueueResult struct {
	TaskID    string // 最终任务 ID。
	Queue     string // 最终队列名。
	Shard     int    // 任务所属 shard。
	Duplicate bool   // true 表示 Redis 中已存在同 task ID 的 payload，未覆盖原任务。
}

// CancelResult 表示一次未到期任务取消的结果。
type CancelResult struct {
	TaskID   string // 被请求取消的任务 ID。
	Queue    string // Producer 配置的队列名。
	Shard    int    // 任务所属 shard。
	Canceled bool   // true 表示任务仍在 delay ZSet 中，并已被删除。
}
