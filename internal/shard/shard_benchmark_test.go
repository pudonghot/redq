package shard

import "testing"

// 基准：评估根据任务 key 选择 shard 的本地 CPU 开销。
func BenchmarkSelect(b *testing.B) {
	for i := 0; i < b.N; i++ {
		if _, err := Select("task-123456789", 128); err != nil {
			b.Fatal(err)
		}
	}
}
