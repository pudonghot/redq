package shard

import "testing"

// 验证同一个分片 key 每次都会落到同一个 shard；期望分片选择稳定，避免任务漂移。
func TestSelectIsDeterministic(t *testing.T) {
	first, err := Select("task-123", 32)
	if err != nil {
		t.Fatalf("Select returned error: %v", err)
	}

	for range 10 {
		next, err := Select("task-123", 32)
		if err != nil {
			t.Fatalf("Select returned error: %v", err)
		}
		if next != first {
			t.Fatalf("Select changed from %d to %d", first, next)
		}
	}
}

// 验证分片结果不会越界；期望 shard 始终位于 [0, shard_count)。
func TestSelectStaysInRange(t *testing.T) {
	for _, key := range []string{"a", "b", "task-123", "biz-key"} {
		shard, err := Select(key, 7)
		if err != nil {
			t.Fatalf("Select returned error: %v", err)
		}
		if shard < 0 || shard >= 7 {
			t.Fatalf("shard = %d, want in [0, 7)", shard)
		}
	}
}

// 验证非法输入会被拒绝；期望空 key 和非正 shard_count 都返回错误。
func TestSelectRejectsInvalidInput(t *testing.T) {
	if _, err := Select("", 16); err == nil {
		t.Fatal("expected empty key error")
	}
	if _, err := Select("task", 0); err == nil {
		t.Fatal("expected shard count error")
	}
}
