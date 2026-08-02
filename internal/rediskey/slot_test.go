package rediskey

import "testing"

// 验证 CRC16 slot 计算符合 Redis Cluster 已知值；期望算法没有偏移或多项式错误。
func TestClusterSlotKnownCRC16Value(t *testing.T) {
	if got, want := ClusterSlot("123456789"), 12739; got != want {
		t.Fatalf("slot = %d, want %d", got, want)
	}
}

// 验证 hash tag 会覆盖完整 key 参与 slot 计算；期望同一 tag 的不同 key 落同一 slot。
func TestClusterSlotUsesHashTag(t *testing.T) {
	first := ClusterSlot("{user1000}.following")
	second := ClusterSlot("{user1000}.followers")
	if first != second {
		t.Fatalf("slots differ: %d != %d", first, second)
	}
}

// 验证同一 queue shard 的所有框架 key 落同一 Redis Cluster slot；期望 Lua 多 key 操作 cluster-safe。
func TestShardKeysShareClusterSlot(t *testing.T) {
	keys, err := NewBuilder("redq").ForShard("email", 7)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}

	slot := ClusterSlot(keys.Delay)
	for _, key := range []string{keys.Payload, keys.Stream, keys.DLQ, keys.Lease, keys.Meta} {
		if got := ClusterSlot(key); got != slot {
			t.Fatalf("slot for %s = %d, want %d", key, got, slot)
		}
	}
}
