package redq

type PayloadCleanupPolicy int

const (
	// PayloadCleanupDefault 使用框架默认策略，目前等价于 PayloadCleanupOnSuccess。
	PayloadCleanupDefault PayloadCleanupPolicy = iota
	// PayloadCleanupOnSuccess 表示 Handler 成功且 ack 成功后删除 payload。
	PayloadCleanupOnSuccess
	// PayloadCleanupNever 表示成功消费后保留 payload，适合审计场景，但需要业务自行处理 retention。
	PayloadCleanupNever
)

func (p PayloadCleanupPolicy) effective() PayloadCleanupPolicy {
	if p == PayloadCleanupDefault {
		return PayloadCleanupOnSuccess
	}
	return p
}

func (p PayloadCleanupPolicy) valid() bool {
	switch p {
	case PayloadCleanupDefault, PayloadCleanupOnSuccess, PayloadCleanupNever:
		return true
	default:
		return false
	}
}
