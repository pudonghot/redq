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

// 验证单条 DLQ replay；期望 replay 前读取 DLQ 消息和 payload，replay payload 会重置 attempt/last_error。
func TestRedisDLQReplayMessage(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	runAt := now.Add(time.Minute)
	task := Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 3,
		Attempt:     3,
		LastError:   "failed",
	}
	encoded, err := encodeTaskEnvelope(task, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	client := &fakeDLQClient{
		messages: []redis.XMessage{
			{
				ID: "10-0",
				Values: map[string]interface{}{
					"task_id": "task-1",
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
		evalValue: 1,
	}
	dlq, err := NewDLQ(client, DLQOptions{
		Namespace: "redq",
		Queue:     queueConfigForConsumerTest(),
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewDLQ returned error: %v", err)
	}

	result, err := dlq.ReplayMessage(context.Background(), 0, "10-0", runAt)
	if err != nil {
		t.Fatalf("ReplayMessage returned error: %v", err)
	}
	if !result.Replayed {
		t.Fatal("replayed = false, want true")
	}
	if result.TaskID != "task-1" {
		t.Fatalf("task id = %q, want task-1", result.TaskID)
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}

	call := client.evals[0]
	if call.script != lua.ReplayDLQTask {
		t.Fatal("replay should use DLQ replay script")
	}
	if got, want := call.keys[0], "redq:{email:0}:payload"; got != want {
		t.Fatalf("payload key = %q, want %q", got, want)
	}
	if got, want := call.keys[1], "redq:{email:0}:delay"; got != want {
		t.Fatalf("delay key = %q, want %q", got, want)
	}
	if got, want := call.keys[2], "redq:{email:0}:dlq"; got != want {
		t.Fatalf("dlq key = %q, want %q", got, want)
	}
	if got, want := call.args[0], "task-1"; got != want {
		t.Fatalf("task id arg = %v, want %v", got, want)
	}
	if got, want := call.args[1], runAt.UnixMilli(); got != want {
		t.Fatalf("run_at arg = %v, want %v", got, want)
	}
	if got, want := call.args[3], "10-0"; got != want {
		t.Fatalf("dlq message id arg = %v, want %v", got, want)
	}

	var envelope taskEnvelope
	payload, ok := call.args[2].(string)
	if !ok {
		t.Fatalf("payload arg type = %T, want string", call.args[2])
	}
	if err := json.Unmarshal([]byte(payload), &envelope); err != nil {
		t.Fatalf("unmarshal replay payload: %v", err)
	}
	if envelope.Attempt != 0 {
		t.Fatalf("attempt = %d, want 0", envelope.Attempt)
	}
	if envelope.LastError != "" {
		t.Fatalf("last error = %q, want empty", envelope.LastError)
	}
	if envelope.RunAtUnixMilli != runAt.UnixMilli() {
		t.Fatalf("run_at = %d, want %d", envelope.RunAtUnixMilli, runAt.UnixMilli())
	}
}

// 验证 DLQ 消息不存在时的错误语义；期望返回 ErrDLQMessageNotFound。
func TestRedisDLQReplayMessageReturnsNotFound(t *testing.T) {
	dlq, err := NewDLQ(&fakeDLQClient{}, DLQOptions{
		Queue: queueConfigForConsumerTest(),
	})
	if err != nil {
		t.Fatalf("NewDLQ returned error: %v", err)
	}

	_, err = dlq.ReplayMessage(context.Background(), 0, "10-0", time.Time{})
	if !errors.Is(err, ErrDLQMessageNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrDLQMessageNotFound)
	}
}

// 验证 DLQ 列表接口；期望从 DLQ Stream 字段和 payload envelope 组合出完整 DLQMessage。
func TestRedisDLQListMessages(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	encoded, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 3,
		Attempt:     3,
		LastError:   "payload failed",
	}, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	client := &fakeDLQClient{
		messages: []redis.XMessage{
			{
				ID: "10-0",
				Values: map[string]interface{}{
					"task_id":              "task-1",
					"error":                "stream failed",
					"failed_at_unix_milli": "1700000001000",
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
	}
	dlq, err := NewDLQ(client, DLQOptions{
		Namespace: "redq",
		Queue:     queueConfigForConsumerTest(),
	})
	if err != nil {
		t.Fatalf("NewDLQ returned error: %v", err)
	}

	messages, err := dlq.ListMessages(context.Background(), DLQListOptions{
		Shard: 0,
		Count: 10,
	})
	if err != nil {
		t.Fatalf("ListMessages returned error: %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("messages = %d, want 1", len(messages))
	}
	message := messages[0]
	if message.ID != "10-0" {
		t.Fatalf("message id = %q, want 10-0", message.ID)
	}
	if message.Task.ID != "task-1" {
		t.Fatalf("task id = %q, want task-1", message.Task.ID)
	}
	if message.Shard != 0 {
		t.Fatalf("shard = %d, want 0", message.Shard)
	}
	if message.Error != "stream failed" {
		t.Fatalf("error = %q, want stream failed", message.Error)
	}
	if !message.FailedAt.Equal(time.UnixMilli(1700000001000)) {
		t.Fatalf("failed_at = %s, want %s", message.FailedAt, time.UnixMilli(1700000001000))
	}
}

// 验证缺失 payload 的 DLQ tombstone 可被查询；期望返回最小 Task 信息，并保留错误和失败时间。
func TestRedisDLQListMessagesSupportsMissingPayloadTombstone(t *testing.T) {
	client := &fakeDLQClient{
		messages: []redis.XMessage{
			{
				ID: "10-0",
				Values: map[string]interface{}{
					"task_id":              "task-1",
					"error":                ErrMissingPayload.Error(),
					"failed_at_unix_milli": "1700000001000",
					"missing_payload":      "1",
				},
			},
		},
	}
	dlq, err := NewDLQ(client, DLQOptions{
		Namespace: "redq",
		Queue:     queueConfigForConsumerTest(),
	})
	if err != nil {
		t.Fatalf("NewDLQ returned error: %v", err)
	}

	messages, err := dlq.ListMessages(context.Background(), DLQListOptions{
		Shard: 0,
		Count: 10,
	})
	if err != nil {
		t.Fatalf("ListMessages returned error: %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("messages = %d, want 1", len(messages))
	}
	message := messages[0]
	if message.Task.ID != "task-1" {
		t.Fatalf("task id = %q, want task-1", message.Task.ID)
	}
	if message.Task.Queue != "email" {
		t.Fatalf("task queue = %q, want email", message.Task.Queue)
	}
	if len(message.Task.Payload) != 0 {
		t.Fatalf("payload length = %d, want 0", len(message.Task.Payload))
	}
	if message.Error != ErrMissingPayload.Error() {
		t.Fatalf("error = %q, want %q", message.Error, ErrMissingPayload.Error())
	}
	if !message.FailedAt.Equal(time.UnixMilli(1700000001000)) {
		t.Fatalf("failed_at = %s, want %s", message.FailedAt, time.UnixMilli(1700000001000))
	}
}

// 验证缺失 payload 的 DLQ tombstone 不能 replay；期望明确返回 ErrMissingPayload，避免创建无 payload 任务。
func TestRedisDLQReplayMessageRejectsMissingPayloadTombstone(t *testing.T) {
	client := &fakeDLQClient{
		messages: []redis.XMessage{
			{
				ID: "10-0",
				Values: map[string]interface{}{
					"task_id":         "task-1",
					"missing_payload": "1",
				},
			},
		},
	}
	dlq, err := NewDLQ(client, DLQOptions{
		Queue: queueConfigForConsumerTest(),
	})
	if err != nil {
		t.Fatalf("NewDLQ returned error: %v", err)
	}

	_, err = dlq.ReplayMessage(context.Background(), 0, "10-0", time.UnixMilli(1700000000000))
	if !errors.Is(err, ErrMissingPayload) {
		t.Fatalf("ReplayMessage error = %v, want %v", err, ErrMissingPayload)
	}
	if len(client.evals) != 0 {
		t.Fatalf("evals = %d, want 0", len(client.evals))
	}
}

// 验证 DLQ 批量 replay；期望先列出 DLQ 消息，再逐条调用 replay Lua。
func TestRedisDLQReplayBatch(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	first, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload-1"),
		RunAt:       now,
		MaxAttempts: 3,
		Attempt:     3,
		LastError:   "failed",
	}, 0, now)
	if err != nil {
		t.Fatalf("encode first task: %v", err)
	}
	second, err := encodeTaskEnvelope(Task{
		ID:          "task-2",
		Queue:       "email",
		Payload:     []byte("payload-2"),
		RunAt:       now,
		MaxAttempts: 3,
		Attempt:     3,
		LastError:   "failed",
	}, 0, now)
	if err != nil {
		t.Fatalf("encode second task: %v", err)
	}

	client := &fakeDLQClient{
		messages: []redis.XMessage{
			{ID: "10-0", Values: map[string]interface{}{"task_id": "task-1"}},
			{ID: "11-0", Values: map[string]interface{}{"task_id": "task-2"}},
		},
		payloads: map[string]string{
			"task-1": string(first),
			"task-2": string(second),
		},
		evalValue: 1,
	}
	dlq, err := NewDLQ(client, DLQOptions{
		Namespace: "redq",
		Queue:     queueConfigForConsumerTest(),
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewDLQ returned error: %v", err)
	}

	results, err := dlq.ReplayBatch(context.Background(), DLQReplayBatchOptions{
		Shard: 0,
		Count: 10,
		RunAt: now.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("ReplayBatch returned error: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	if len(client.evals) != 2 {
		t.Fatalf("evals = %d, want 2", len(client.evals))
	}
	if results[0].TaskID != "task-1" || results[1].TaskID != "task-2" {
		t.Fatalf("task ids = %q, %q; want task-1, task-2", results[0].TaskID, results[1].TaskID)
	}
}

type fakeDLQClient struct {
	messages  []redis.XMessage
	rangeErr  error
	payloads  map[string]string
	evals     []evalCall
	evalValue int64
	evalErr   error
}

func (c *fakeDLQClient) XRangeN(ctx context.Context, stream, start, stop string, count int64) *redis.XMessageSliceCmd {
	if c.rangeErr != nil {
		return redis.NewXMessageSliceCmdResult(nil, c.rangeErr)
	}
	if start == stop && start != "-" && start != "+" {
		for _, message := range c.messages {
			if message.ID == start {
				return redis.NewXMessageSliceCmdResult([]redis.XMessage{message}, nil)
			}
		}
		return redis.NewXMessageSliceCmdResult(nil, nil)
	}
	return redis.NewXMessageSliceCmdResult(c.messages, nil)
}

func (c *fakeDLQClient) HGet(ctx context.Context, _ string, field string) *redis.StringCmd {
	cmd := redis.NewStringCmd(ctx)
	value, ok := c.payloads[field]
	if !ok {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	cmd.SetVal(value)
	return cmd
}

func (c *fakeDLQClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	c.evals = append(c.evals, evalCall{
		script: script,
		keys:   append([]string(nil), keys...),
		args:   append([]interface{}(nil), args...),
	})

	cmd := redis.NewCmd(ctx)
	if c.evalErr != nil {
		cmd.SetErr(c.evalErr)
		return cmd
	}
	cmd.SetVal(c.evalValue)
	return cmd
}
