package redq

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pudonghot/redq/internal/lua"
)

// 验证 Producer 的正常入队路径；期望生成 task ID、选择 shard、编码 envelope，并调用 Lua 写 payload hash + delay ZSet。
func TestRedisProducerEnqueue(t *testing.T) {
	client := &fakeProducerClient{value: int64(1)}
	now := time.UnixMilli(1700000000000)
	runAt := now.Add(5 * time.Minute)

	producer, err := NewProducer(client, ProducerOptions{
		Namespace: "redq",
		Queue: QueueConfig{
			Name:            "email",
			Shards:          8,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 5,
		},
		IDGenerator: func() (string, error) {
			return "generated-id", nil
		},
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	result, err := producer.Enqueue(context.Background(), Task{
		Payload: []byte(`{"hello":"world"}`),
		RunAt:   runAt,
	})
	if err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	if result.TaskID != "generated-id" {
		t.Fatalf("task id = %q, want generated-id", result.TaskID)
	}
	if result.Queue != "email" {
		t.Fatalf("queue = %q, want email", result.Queue)
	}
	if result.Duplicate {
		t.Fatal("duplicate = true, want false")
	}

	call := client.onlyCall(t)
	if len(call.keys) != 2 {
		t.Fatalf("keys length = %d, want 2", len(call.keys))
	}
	expectedPayloadKeyPrefix := "redq:{email:"
	if got := call.keys[0]; len(got) < len(expectedPayloadKeyPrefix) || got[:len(expectedPayloadKeyPrefix)] != expectedPayloadKeyPrefix {
		t.Fatalf("payload key = %q, want prefix %q", got, expectedPayloadKeyPrefix)
	}
	if got, want := call.args[0], "generated-id"; got != want {
		t.Fatalf("task id arg = %v, want %v", got, want)
	}
	if got, want := call.args[1], runAt.UnixMilli(); got != want {
		t.Fatalf("run_at arg = %v, want %v", got, want)
	}

	var envelope taskEnvelope
	payload, ok := call.args[2].(string)
	if !ok {
		t.Fatalf("payload arg type = %T, want string", call.args[2])
	}
	if err := json.Unmarshal([]byte(payload), &envelope); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if string(envelope.Payload) != `{"hello":"world"}` {
		t.Fatalf("envelope payload = %q", string(envelope.Payload))
	}
	if envelope.ID != "generated-id" {
		t.Fatalf("envelope id = %q, want generated-id", envelope.ID)
	}
	if envelope.Queue != "email" {
		t.Fatalf("envelope queue = %q, want email", envelope.Queue)
	}
	if envelope.MaxAttempts != 5 {
		t.Fatalf("envelope max attempts = %d, want 5", envelope.MaxAttempts)
	}
	if envelope.RunAtUnixMilli != runAt.UnixMilli() {
		t.Fatalf("envelope run_at = %d, want %d", envelope.RunAtUnixMilli, runAt.UnixMilli())
	}
	if envelope.CreatedAt != now.UnixMilli() {
		t.Fatalf("envelope created_at = %d, want %d", envelope.CreatedAt, now.UnixMilli())
	}
}

// 验证重复 task ID 的返回语义；期望 Redis Lua 返回 0 时 Producer 标记 Duplicate=true。
func TestRedisProducerEnqueueDuplicate(t *testing.T) {
	client := &fakeProducerClient{value: int64(0)}
	producer, err := NewProducer(client, DefaultProducerOptions("email"))
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	result, err := producer.Enqueue(context.Background(), Task{
		ID:      "task-1",
		Queue:   "email",
		Payload: []byte("payload"),
		RunAt:   time.UnixMilli(1700000000000),
	})
	if err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	if !result.Duplicate {
		t.Fatal("duplicate = false, want true")
	}
}

// 验证取消未到期任务；期望 Producer 选择同一 shard，并调用 Lua 删除 payload hash + delay ZSet。
func TestRedisProducerCancel(t *testing.T) {
	client := &fakeProducerClient{value: int64(1)}
	producer, err := NewProducer(client, ProducerOptions{
		Namespace: "redq",
		Queue: QueueConfig{
			Name:            "email",
			Shards:          8,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 3,
		},
		Now: time.Now,
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	result, err := producer.Cancel(context.Background(), "task-cancel-1")
	if err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	if result.TaskID != "task-cancel-1" {
		t.Fatalf("task id = %q, want task-cancel-1", result.TaskID)
	}
	if result.Queue != "email" {
		t.Fatalf("queue = %q, want email", result.Queue)
	}
	if !result.Canceled {
		t.Fatal("canceled = false, want true")
	}

	call := client.onlyCall(t)
	if call.script != lua.CancelTask {
		t.Fatal("Cancel used unexpected Lua script")
	}
	if len(call.keys) != 2 {
		t.Fatalf("keys length = %d, want 2", len(call.keys))
	}
	expectedPayloadKeyPrefix := "redq:{email:"
	if got := call.keys[0]; len(got) < len(expectedPayloadKeyPrefix) || got[:len(expectedPayloadKeyPrefix)] != expectedPayloadKeyPrefix {
		t.Fatalf("payload key = %q, want prefix %q", got, expectedPayloadKeyPrefix)
	}
	if got, want := call.args[0], "task-cancel-1"; got != want {
		t.Fatalf("task id arg = %v, want %v", got, want)
	}
}

// 验证取消不存在或已进入 Stream 的任务；期望返回 Canceled=false，不视为错误。
func TestRedisProducerCancelMissing(t *testing.T) {
	client := &fakeProducerClient{value: int64(0)}
	producer, err := NewProducer(client, DefaultProducerOptions("email"))
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	result, err := producer.Cancel(context.Background(), "task-missing")
	if err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	if result.Canceled {
		t.Fatal("canceled = true, want false")
	}
}

// 验证空 task ID 会在本地拒绝，避免访问 Redis。
func TestRedisProducerCancelRejectsEmptyTaskID(t *testing.T) {
	client := &fakeProducerClient{value: int64(1)}
	producer, err := NewProducer(client, DefaultProducerOptions("email"))
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	_, err = producer.Cancel(context.Background(), "")
	if err == nil {
		t.Fatal("expected empty task ID error")
	}
	if len(client.calls) != 0 {
		t.Fatalf("eval calls = %d, want 0", len(client.calls))
	}
}

// 验证 Redis Eval 错误会向上返回，并保留原始错误供 errors.Is 判断。
func TestRedisProducerCancelReturnsEvalError(t *testing.T) {
	want := errors.New("redis failed")
	producer, err := NewProducer(&fakeProducerClient{err: want}, DefaultProducerOptions("email"))
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	_, err = producer.Cancel(context.Background(), "task-cancel-err")
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want wrapping %v", err, want)
	}
}

// 验证 payload 大小限制；期望超限任务在本地校验阶段失败，且不会访问 Redis。
func TestRedisProducerEnqueueRejectsOversizedPayload(t *testing.T) {
	client := &fakeProducerClient{value: int64(1)}
	producer, err := NewProducer(client, ProducerOptions{
		Queue: QueueConfig{
			Name:            "email",
			Shards:          1,
			MaxPayloadBytes: 3,
			DefaultAttempts: 3,
		},
		IDGenerator: func() (string, error) {
			return "task-1", nil
		},
		Now: time.Now,
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	_, err = producer.Enqueue(context.Background(), Task{
		Payload: []byte("too large"),
	})
	if err == nil {
		t.Fatal("expected oversized payload error")
	}
	if len(client.calls) != 0 {
		t.Fatalf("eval calls = %d, want 0", len(client.calls))
	}
}

// 验证 ID 生成失败会向上返回；期望错误被包装但仍可通过 errors.Is 判断来源。
func TestRedisProducerEnqueueReturnsIDGeneratorError(t *testing.T) {
	want := errors.New("id generator failed")
	producer, err := NewProducer(&fakeProducerClient{value: int64(1)}, ProducerOptions{
		Queue: DefaultQueueConfig("email"),
		IDGenerator: func() (string, error) {
			return "", want
		},
		Now: time.Now,
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	_, err = producer.Enqueue(context.Background(), Task{
		Payload: []byte("payload"),
	})
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want wrapping %v", err, want)
	}
}

// 验证 Producer 是单队列实例；期望显式传入其他 queue 时本地拒绝，避免配置和实际 Redis key 不一致。
func TestRedisProducerEnqueueRejectsQueueMismatch(t *testing.T) {
	client := &fakeProducerClient{value: int64(1)}
	producer, err := NewProducer(client, ProducerOptions{
		Queue: QueueConfig{
			Name:            "email",
			Shards:          4,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 3,
		},
		IDGenerator: func() (string, error) {
			return "task-1", nil
		},
		Now: time.Now,
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	_, err = producer.Enqueue(context.Background(), Task{
		Queue:   "sms",
		Payload: []byte("payload"),
	})
	if err == nil {
		t.Fatal("expected queue mismatch error")
	}
	if len(client.calls) != 0 {
		t.Fatalf("eval calls = %d, want 0", len(client.calls))
	}
}

// 验证 shard 选择只依赖 task ID；期望同一 task ID 换不同 IdempotencyKey 仍落到同一 payload/delay key。
func TestRedisProducerEnqueueShardsByTaskIDOnly(t *testing.T) {
	client := &fakeProducerClient{value: int64(1)}
	producer, err := NewProducer(client, ProducerOptions{
		Namespace: "redq",
		Queue: QueueConfig{
			Name:            "email",
			Shards:          16,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 3,
		},
		Now: time.Now,
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	for _, idempotencyKey := range []string{"biz-key-a", "biz-key-b"} {
		_, err := producer.Enqueue(context.Background(), Task{
			ID:             "same-task-id",
			Payload:        []byte("payload"),
			RunAt:          time.UnixMilli(1700000000000),
			IdempotencyKey: idempotencyKey,
		})
		if err != nil {
			t.Fatalf("Enqueue returned error: %v", err)
		}
	}

	if len(client.calls) != 2 {
		t.Fatalf("eval calls = %d, want 2", len(client.calls))
	}
	if client.calls[0].keys[0] != client.calls[1].keys[0] {
		t.Fatalf("payload keys differ: %q vs %q", client.calls[0].keys[0], client.calls[1].keys[0])
	}
	if client.calls[0].keys[1] != client.calls[1].keys[1] {
		t.Fatalf("delay keys differ: %q vs %q", client.calls[0].keys[1], client.calls[1].keys[1])
	}
}

type fakeProducerClient struct {
	value int64
	err   error
	calls []evalCall
}

type evalCall struct {
	script string
	keys   []string
	args   []interface{}
}

func (c *fakeProducerClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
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
	cmd.SetVal(c.value)
	return cmd
}

func (c *fakeProducerClient) onlyCall(t *testing.T) evalCall {
	t.Helper()
	if len(c.calls) != 1 {
		t.Fatalf("eval calls = %d, want 1", len(c.calls))
	}
	return c.calls[0]
}
