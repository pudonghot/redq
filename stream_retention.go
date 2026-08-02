package redq

type StreamRetentionPolicy int

const (
	// StreamRetentionDefault 使用框架默认策略，目前等价于 StreamRetentionDeleteOnAck。
	StreamRetentionDefault StreamRetentionPolicy = iota
	// StreamRetentionDeleteOnAck 表示消息 ack 成功后删除原 Stream entry，避免 Stream 长期无限增长。
	StreamRetentionDeleteOnAck
	// StreamRetentionKeep 表示 ack 后保留原 Stream entry，适合需要自行审计或外部裁剪的场景。
	StreamRetentionKeep
)

func (p StreamRetentionPolicy) effective() StreamRetentionPolicy {
	if p == StreamRetentionDefault {
		return StreamRetentionDeleteOnAck
	}
	return p
}

func (p StreamRetentionPolicy) valid() bool {
	switch p {
	case StreamRetentionDefault, StreamRetentionDeleteOnAck, StreamRetentionKeep:
		return true
	default:
		return false
	}
}

func (p StreamRetentionPolicy) deleteOnAck() bool {
	return p.effective() == StreamRetentionDeleteOnAck
}
