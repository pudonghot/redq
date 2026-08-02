package redq

import (
	"testing"
	"time"
)

// 基准：评估 task envelope JSON 编码的本地 CPU 开销。
func BenchmarkEncodeTaskEnvelope(b *testing.B) {
	task := Task{
		ID:          "task-123456789",
		Queue:       "email",
		Payload:     []byte(`{"kind":"benchmark","value":123}`),
		RunAt:       time.UnixMilli(1700000000000),
		MaxAttempts: 3,
		Metadata: map[string]string{
			"trace_id": "trace-123",
		},
	}
	now := time.UnixMilli(1699999999000)

	for i := 0; i < b.N; i++ {
		if _, err := encodeTaskEnvelope(task, i%128, now); err != nil {
			b.Fatal(err)
		}
	}
}
