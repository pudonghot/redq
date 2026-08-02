package redq

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pudonghot/redq/internal/lua"
)

// 验证 Scheduler 单轮调度逻辑；期望先抢占 shard lease，抢到后再把到期任务移动到 Stream。
func TestRedisSchedulerRunOnce(t *testing.T) {
	client := &fakeSchedulerClient{values: []int64{1, 3, 0}}
	now := time.UnixMilli(1700000000000)

	scheduler, err := NewScheduler(client, SchedulerOptions{
		Namespace: "redq",
		Queue: QueueConfig{
			Name:            "email",
			Shards:          2,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 3,
		},
		InstanceID:      "scheduler-1",
		BatchSize:       50,
		TickInterval:    time.Second,
		LeaseTTL:        10 * time.Second,
		ShutdownTimeout: time.Second,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewScheduler returned error: %v", err)
	}

	moved, err := scheduler.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if moved != 3 {
		t.Fatalf("moved = %d, want 3", moved)
	}

	if len(client.calls) != 3 {
		t.Fatalf("eval calls = %d, want 3", len(client.calls))
	}

	claim := client.calls[0]
	if claim.script != lua.ClaimLease {
		t.Fatal("first call should claim shard 0")
	}
	if got, want := claim.keys[0], "redq:{email:0}:lease"; got != want {
		t.Fatalf("claim key = %q, want %q", got, want)
	}
	if got, want := claim.args[0], "scheduler-1"; got != want {
		t.Fatalf("owner arg = %v, want %v", got, want)
	}
	if got, want := claim.args[1], int64(10000); got != want {
		t.Fatalf("ttl arg = %v, want %v", got, want)
	}

	move := client.calls[1]
	if move.script != lua.MoveDueTasks {
		t.Fatal("second call should move due tasks for shard 0")
	}
	if got, want := move.keys[0], "redq:{email:0}:delay"; got != want {
		t.Fatalf("delay key = %q, want %q", got, want)
	}
	if got, want := move.keys[1], "redq:{email:0}:stream"; got != want {
		t.Fatalf("stream key = %q, want %q", got, want)
	}
	if got, want := move.args[0], now.UnixMilli(); got != want {
		t.Fatalf("now arg = %v, want %v", got, want)
	}
	if got, want := move.args[1], 50; got != want {
		t.Fatalf("batch arg = %v, want %v", got, want)
	}
	if got, want := move.args[2], "email"; got != want {
		t.Fatalf("queue arg = %v, want %v", got, want)
	}
	if got, want := move.args[3], "0"; got != want {
		t.Fatalf("shard arg = %v, want %v", got, want)
	}

	claimShard1 := client.calls[2]
	if got, want := claimShard1.keys[0], "redq:{email:1}:lease"; got != want {
		t.Fatalf("claim shard 1 key = %q, want %q", got, want)
	}
}

// 验证 Scheduler 释放 shard lease 的 Lua 调用；期望只按当前 instanceID 释放对应 shard 的 lease key。
func TestRedisSchedulerReleaseShard(t *testing.T) {
	client := &fakeSchedulerClient{values: []int64{1}}
	scheduler, err := NewScheduler(client, SchedulerOptions{
		Queue:           DefaultQueueConfig("email"),
		InstanceID:      "scheduler-1",
		TickInterval:    time.Second,
		LeaseTTL:        10 * time.Second,
		ShutdownTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewScheduler returned error: %v", err)
	}

	if err := scheduler.releaseShard(context.Background(), 3); err != nil {
		t.Fatalf("releaseShard returned error: %v", err)
	}

	call := client.onlyCall(t)
	if call.script != lua.ReleaseLease {
		t.Fatal("release call should use release lease script")
	}
	if got, want := call.keys[0], "redq:{email:3}:lease"; got != want {
		t.Fatalf("release key = %q, want %q", got, want)
	}
	if got, want := call.args[0], "scheduler-1"; got != want {
		t.Fatalf("owner arg = %v, want %v", got, want)
	}
}

// 验证 Redis Eval 错误会从 Scheduler 返回；期望调用方能感知 Redis 故障。
func TestRedisSchedulerRunOnceReturnsEvalError(t *testing.T) {
	want := errors.New("redis unavailable")
	client := &fakeSchedulerClient{err: want}
	scheduler, err := NewScheduler(client, SchedulerOptions{
		Queue:           DefaultQueueConfig("email"),
		InstanceID:      "scheduler-1",
		TickInterval:    time.Second,
		LeaseTTL:        10 * time.Second,
		ShutdownTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewScheduler returned error: %v", err)
	}

	_, err = scheduler.RunOnce(context.Background())
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want wrapping %v", err, want)
	}
}

// 验证 Scheduler lease TTL 必须长于 tick interval；期望过短 lease 被配置校验拒绝。
func TestSchedulerOptionsValidateRejectsShortLease(t *testing.T) {
	options := DefaultSchedulerOptions("email")
	options.InstanceID = "scheduler-1"
	options.TickInterval = 10 * time.Second
	options.LeaseTTL = time.Second

	if err := options.Validate(); err == nil {
		t.Fatal("expected lease ttl validation error")
	}
}

type fakeSchedulerClient struct {
	values []int64
	err    error
	calls  []evalCall
}

func (c *fakeSchedulerClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	c.calls = append(c.calls, evalCall{
		script: script,
		keys:   append([]string(nil), keys...),
		args:   append([]interface{}(nil), args...),
	})

	cmd := redis.NewCmd(ctx)
	if c.err != nil {
		cmd.SetErr(c.err)
		return cmd
	}
	if len(c.values) == 0 {
		cmd.SetVal(int64(0))
		return cmd
	}

	value := c.values[0]
	c.values = c.values[1:]
	cmd.SetVal(value)
	return cmd
}

func (c *fakeSchedulerClient) onlyCall(t *testing.T) evalCall {
	t.Helper()
	if len(c.calls) != 1 {
		t.Fatalf("eval calls = %d, want 1", len(c.calls))
	}
	return c.calls[0]
}
