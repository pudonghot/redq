package rediskey

import "testing"

// 基准：评估每次构造一组 shard key 的本地 CPU 开销。
func BenchmarkBuilderForShard(b *testing.B) {
	builder := NewBuilder("redq")
	for i := 0; i < b.N; i++ {
		if _, err := builder.ForShard("email", i%128); err != nil {
			b.Fatal(err)
		}
	}
}

// 基准：评估 Redis Cluster slot 计算的本地 CPU 开销。
func BenchmarkClusterSlot(b *testing.B) {
	key := "redq:{email:42}:stream"
	for i := 0; i < b.N; i++ {
		_ = ClusterSlot(key)
	}
}
