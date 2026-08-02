package rediskey

import "testing"

// 验证 key builder 会生成固定 Redis key 格式；期望 delay/payload/stream/dlq/lease/meta 都带同一 queue shard。
func TestBuilderForShard(t *testing.T) {
	keys, err := NewBuilder("redq").ForShard("email", 3)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}

	assertEqual(t, keys.Delay, "redq:{email:3}:delay")
	assertEqual(t, keys.Payload, "redq:{email:3}:payload")
	assertEqual(t, keys.Stream, "redq:{email:3}:stream")
	assertEqual(t, keys.DLQ, "redq:{email:3}:dlq")
	assertEqual(t, keys.Lease, "redq:{email:3}:lease")
	assertEqual(t, keys.Meta, "redq:{email:3}:meta")
}

// 验证同一 shard 的所有 key 共享 Redis hash tag；期望 Redis Cluster 下可被同一个 Lua 脚本操作。
func TestBuilderKeysShareHashTag(t *testing.T) {
	keys, err := NewBuilder("redq").ForShard("orders", 11)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}

	tag, ok := HashTag(keys.Delay)
	if !ok {
		t.Fatalf("delay key does not contain hash tag: %s", keys.Delay)
	}

	for _, key := range []string{keys.Payload, keys.Stream, keys.DLQ, keys.Lease, keys.Meta} {
		other, ok := HashTag(key)
		if !ok {
			t.Fatalf("key does not contain hash tag: %s", key)
		}
		if other != tag {
			t.Fatalf("hash tag = %q, want %q for key %s", other, tag, key)
		}
	}
}

// 验证非法 queue name 被拒绝；期望避免业务传入破坏 hash tag 结构的名称。
func TestBuilderRejectsInvalidQueue(t *testing.T) {
	if _, err := NewBuilder("redq").ForShard("bad{name}", 0); err == nil {
		t.Fatal("expected invalid queue error")
	}
}

// 验证负数 shard 被拒绝；期望 key builder 不生成非法分片 key。
func TestBuilderRejectsNegativeShard(t *testing.T) {
	if _, err := NewBuilder("redq").ForShard("email", -1); err == nil {
		t.Fatal("expected invalid shard error")
	}
}

func assertEqual(t *testing.T, got string, want string) {
	t.Helper()
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
