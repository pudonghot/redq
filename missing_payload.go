package redq

type MissingPayloadPolicy int

const (
	// MissingPayloadDefault 使用框架默认策略，目前等价于 MissingPayloadMoveToDLQ。
	MissingPayloadDefault MissingPayloadPolicy = iota
	// MissingPayloadMoveToDLQ 表示 payload 丢失时 ack 原消息，并写入一条无 payload 的 DLQ tombstone。
	MissingPayloadMoveToDLQ
	// MissingPayloadKeepPending 表示 payload 丢失时返回错误并保留 pending，便于人工排查。
	MissingPayloadKeepPending
)

func (p MissingPayloadPolicy) effective() MissingPayloadPolicy {
	if p == MissingPayloadDefault {
		return MissingPayloadMoveToDLQ
	}
	return p
}

func (p MissingPayloadPolicy) valid() bool {
	switch p {
	case MissingPayloadDefault, MissingPayloadMoveToDLQ, MissingPayloadKeepPending:
		return true
	default:
		return false
	}
}
