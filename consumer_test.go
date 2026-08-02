package redq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pudonghot/redq/internal/lua"
)

// 验证 Consumer 成功消费路径；期望读取 Stream、加载 payload、执行 Handler，并通过 Lua ack 后清理 payload。
func TestRedisConsumerRunOnceHandlesAndAcks(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	task := Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 3,
	}
	encoded, err := encodeTaskEnvelope(task, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	handler := &recordingHandler{}
	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{
						ID: "1-0",
						Values: map[string]interface{}{
							"task_id": "task-1",
						},
					},
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
	}

	consumer, err := NewConsumer(client, handler, ConsumerOptions{
		Namespace:    "redq",
		Queue:        queueConfigForConsumerTest(),
		Group:        "workers",
		ConsumerName: "consumer-1",
		ReadCount:    10,
		PollInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1", handled)
	}
	if len(handler.tasks) != 1 {
		t.Fatalf("handled tasks = %d, want 1", len(handler.tasks))
	}
	if handler.tasks[0].ID != "task-1" {
		t.Fatalf("task id = %q, want task-1", handler.tasks[0].ID)
	}
	if len(client.acks) != 0 {
		t.Fatalf("direct acks = %d, want 0", len(client.acks))
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
	call := client.evals[0]
	if call.script != lua.AckTask {
		t.Fatal("success should use ack script")
	}
	if got, want := call.keys[0], "redq:{email:0}:payload"; got != want {
		t.Fatalf("payload key = %q, want %q", got, want)
	}
	if got, want := call.keys[1], "redq:{email:0}:stream"; got != want {
		t.Fatalf("stream key = %q, want %q", got, want)
	}
	if got, want := call.args[0], "task-1"; got != want {
		t.Fatalf("task id arg = %v, want %v", got, want)
	}
	if got, want := call.args[1], "workers"; got != want {
		t.Fatalf("group arg = %v, want %v", got, want)
	}
	if got, want := call.args[2], "consumer-1"; got != want {
		t.Fatalf("consumer arg = %v, want %v", got, want)
	}
	if got, want := call.args[3], "1-0"; got != want {
		t.Fatalf("message id arg = %v, want %v", got, want)
	}
	if got, want := call.args[4], 1; got != want {
		t.Fatalf("delete payload arg = %v, want %v", got, want)
	}
	if got, want := call.args[5], 1; got != want {
		t.Fatalf("delete stream arg = %v, want %v", got, want)
	}
	if len(client.groupCreates) != 1 {
		t.Fatalf("group creates = %d, want 1", len(client.groupCreates))
	}
}

// 验证关闭成功 payload 清理时的行为；期望成功消费仍通过 Lua 校验消息所有权并 ack，但不删除 payload。
func TestRedisConsumerRunOnceCanAckWithoutPayloadCleanup(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	encoded, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 3,
	}, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{
						ID: "1-0",
						Values: map[string]interface{}{
							"task_id": "task-1",
						},
					},
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
	}
	consumer, err := NewConsumer(client, &recordingHandler{}, ConsumerOptions{
		Namespace:      "redq",
		Queue:          queueConfigForConsumerTest(),
		Group:          "workers",
		ConsumerName:   "consumer-1",
		PollInterval:   time.Second,
		PayloadCleanup: PayloadCleanupNever,
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	if _, err := consumer.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
	if len(client.acks) != 0 {
		t.Fatalf("acks = %d, want 0", len(client.acks))
	}
	call := client.evals[0]
	if call.script != lua.AckTask {
		t.Fatal("success should use ack script")
	}
	if got, want := call.args[4], 0; got != want {
		t.Fatalf("delete payload arg = %v, want %v", got, want)
	}
	if got, want := call.args[5], 1; got != want {
		t.Fatalf("delete stream arg = %v, want %v", got, want)
	}
}

// 验证关闭 Stream 删除策略时的行为；期望成功消费 ack 后保留原 Stream entry，只清理 payload。
func TestRedisConsumerRunOnceCanKeepStreamEntry(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	encoded, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 3,
	}, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{ID: "1-0", Values: map[string]interface{}{"task_id": "task-1"}},
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
	}
	consumer, err := NewConsumer(client, &recordingHandler{}, ConsumerOptions{
		Namespace:       "redq",
		Queue:           queueConfigForConsumerTest(),
		Group:           "workers",
		ConsumerName:    "consumer-1",
		PollInterval:    time.Second,
		StreamRetention: StreamRetentionKeep,
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	if _, err := consumer.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
	if got, want := client.evals[0].args[4], 1; got != want {
		t.Fatalf("delete payload arg = %v, want %v", got, want)
	}
	if got, want := client.evals[0].args[5], 0; got != want {
		t.Fatalf("delete stream arg = %v, want %v", got, want)
	}
}

// 验证 Consumer 的并发配置生效；期望 Concurrency=2 时同一批次内两个 Handler 能同时运行。
func TestRedisConsumerRunOnceUsesConfiguredConcurrency(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	first, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload-1"),
		RunAt:       now,
		MaxAttempts: 3,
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
	}, 0, now)
	if err != nil {
		t.Fatalf("encode second task: %v", err)
	}

	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{ID: "1-0", Values: map[string]interface{}{"task_id": "task-1"}},
					{ID: "2-0", Values: map[string]interface{}{"task_id": "task-2"}},
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(first),
			"task-2": string(second),
		},
	}
	handler := newBlockingHandler(2)
	consumer, err := NewConsumer(client, handler, ConsumerOptions{
		Namespace:    "redq",
		Queue:        queueConfigForConsumerTest(),
		Group:        "workers",
		ConsumerName: "consumer-1",
		ReadCount:    2,
		Concurrency:  2,
		PollInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	type runResult struct {
		handled int
		err     error
	}
	done := make(chan runResult, 1)
	go func() {
		handled, err := consumer.RunOnce(context.Background())
		done <- runResult{handled: handled, err: err}
	}()

	for i := 0; i < 2; i++ {
		select {
		case <-handler.started:
		case result := <-done:
			t.Fatalf("RunOnce finished early: handled=%d err=%v", result.handled, result.err)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for concurrent handlers")
		}
	}
	close(handler.release)

	select {
	case result := <-done:
		if result.err != nil {
			t.Fatalf("RunOnce returned error: %v", result.err)
		}
		if result.handled != 2 {
			t.Fatalf("handled = %d, want 2", result.handled)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for RunOnce")
	}

	if got := handler.maxConcurrent(); got != 2 {
		t.Fatalf("max concurrency = %d, want 2", got)
	}
}

// 验证 Handler 失败但未达到最大尝试次数时进入 retry；期望写回 delay ZSet、更新 attempt/last_error，并 ack 原消息。
func TestRedisConsumerRunOnceRetriesOnHandlerError(t *testing.T) {
	want := errors.New("handler failed")
	now := time.UnixMilli(1700000000000)
	encoded, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 3,
	}, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{
						ID: "1-0",
						Values: map[string]interface{}{
							"task_id": "task-1",
						},
					},
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
	}
	consumer, err := NewConsumer(client, handlerFunc(func(context.Context, *Task) error {
		return want
	}), ConsumerOptions{
		Queue:        queueConfigForConsumerTest(),
		Group:        "workers",
		ConsumerName: "consumer-1",
		PollInterval: time.Second,
		RetryPolicy:  FixedRetryPolicy{Interval: 5 * time.Second},
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1", handled)
	}
	if len(client.acks) != 0 {
		t.Fatalf("acks = %d, want 0", len(client.acks))
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
	call := client.evals[0]
	if call.script != lua.RetryTask {
		t.Fatal("handler failure should use retry script")
	}
	if got, want := call.keys[0], "redq:{email:0}:payload"; got != want {
		t.Fatalf("payload key = %q, want %q", got, want)
	}
	if got, want := call.keys[1], "redq:{email:0}:delay"; got != want {
		t.Fatalf("delay key = %q, want %q", got, want)
	}
	if got, want := call.keys[2], "redq:{email:0}:stream"; got != want {
		t.Fatalf("stream key = %q, want %q", got, want)
	}
	if got, want := call.args[1], now.Add(5*time.Second).UnixMilli(); got != want {
		t.Fatalf("next run arg = %v, want %v", got, want)
	}
	if got, want := call.args[4], "consumer-1"; got != want {
		t.Fatalf("consumer arg = %v, want %v", got, want)
	}
	if got, want := call.args[6], 1; got != want {
		t.Fatalf("delete stream arg = %v, want %v", got, want)
	}
}

// 验证 Handler 失败且达到最大尝试次数时进入 DLQ；期望调用 DLQ Lua，而不是继续 retry。
func TestRedisConsumerRunOnceMovesToDLQAfterMaxAttempts(t *testing.T) {
	want := errors.New("handler failed")
	now := time.UnixMilli(1700000000000)
	encoded, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 1,
	}, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{
						ID: "1-0",
						Values: map[string]interface{}{
							"task_id": "task-1",
						},
					},
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
	}
	consumer, err := NewConsumer(client, handlerFunc(func(context.Context, *Task) error {
		return want
	}), ConsumerOptions{
		Queue:        queueConfigForConsumerTest(),
		Group:        "workers",
		ConsumerName: "consumer-1",
		PollInterval: time.Second,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1", handled)
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
	call := client.evals[0]
	if call.script != lua.MoveToDLQ {
		t.Fatal("max attempts failure should use DLQ script")
	}
	if got, want := call.keys[1], "redq:{email:0}:dlq"; got != want {
		t.Fatalf("dlq key = %q, want %q", got, want)
	}
	if got, want := call.args[3], "consumer-1"; got != want {
		t.Fatalf("consumer arg = %v, want %v", got, want)
	}
	if got, want := call.args[5], "handler failed"; got != want {
		t.Fatalf("error arg = %v, want %v", got, want)
	}
	if got, want := call.args[7], 1; got != want {
		t.Fatalf("delete stream arg = %v, want %v", got, want)
	}
}

// 验证 retry Lua 返回 0 的 stale 消息场景；期望不写成成功处理计数，也不把 stale 当成致命错误中断消费循环。
func TestRedisConsumerRunOnceSkipsStaleRetryResult(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	encoded, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 3,
	}, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{ID: "1-0", Values: map[string]interface{}{"task_id": "task-1"}},
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
		evalValue:    0,
		evalValueSet: true,
	}
	consumer, err := NewConsumer(client, handlerFunc(func(context.Context, *Task) error {
		return errors.New("retry stale")
	}), ConsumerOptions{
		Namespace:    "redq",
		Queue:        queueConfigForConsumerTest(),
		Group:        "workers",
		ConsumerName: "consumer-1",
		PollInterval: time.Second,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if handled != 0 {
		t.Fatalf("handled = %d, want 0", handled)
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
}

// 验证 DLQ Lua 返回 0 的 stale 消息场景；期望不产生成功计数，避免把已失去所有权的消息误判为已隔离。
func TestRedisConsumerRunOnceSkipsStaleDLQResult(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	encoded, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 1,
	}, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{ID: "1-0", Values: map[string]interface{}{"task_id": "task-1"}},
				},
			},
		},
		payloads: map[string]string{
			"task-1": string(encoded),
		},
		evalValue:    0,
		evalValueSet: true,
	}
	consumer, err := NewConsumer(client, handlerFunc(func(context.Context, *Task) error {
		return errors.New("dlq stale")
	}), ConsumerOptions{
		Namespace:    "redq",
		Queue:        queueConfigForConsumerTest(),
		Group:        "workers",
		ConsumerName: "consumer-1",
		PollInterval: time.Second,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if handled != 0 {
		t.Fatalf("handled = %d, want 0", handled)
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
}

// 验证 payload 丢失的默认处理；期望不调用业务 Handler，直接把消息 ack 并写入 DLQ tombstone。
func TestRedisConsumerRunOnceMovesMissingPayloadToDLQ(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{ID: "1-0", Values: map[string]interface{}{"task_id": "task-1"}},
				},
			},
		},
	}
	handler := &recordingHandler{}
	consumer, err := NewConsumer(client, handler, ConsumerOptions{
		Namespace:    "redq",
		Queue:        queueConfigForConsumerTest(),
		Group:        "workers",
		ConsumerName: "consumer-1",
		PollInterval: time.Second,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1", handled)
	}
	if len(handler.tasks) != 0 {
		t.Fatalf("handler tasks = %d, want 0", len(handler.tasks))
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
	call := client.evals[0]
	if call.script != lua.MoveMissingPayloadToDLQ {
		t.Fatal("missing payload should use missing-payload DLQ script")
	}
	if got, want := call.keys[0], "redq:{email:0}:dlq"; got != want {
		t.Fatalf("dlq key = %q, want %q", got, want)
	}
	if got, want := call.keys[1], "redq:{email:0}:stream"; got != want {
		t.Fatalf("stream key = %q, want %q", got, want)
	}
	if got, want := call.args[0], "task-1"; got != want {
		t.Fatalf("task id arg = %v, want %v", got, want)
	}
	if got, want := call.args[1], "email"; got != want {
		t.Fatalf("queue arg = %v, want %v", got, want)
	}
	if got, want := call.args[4], "consumer-1"; got != want {
		t.Fatalf("consumer arg = %v, want %v", got, want)
	}
	if got, want := call.args[6], ErrMissingPayload.Error(); got != want {
		t.Fatalf("error arg = %v, want %v", got, want)
	}
	if got, want := call.args[7], now.UnixMilli(); got != want {
		t.Fatalf("failed at arg = %v, want %v", got, want)
	}
	if got, want := call.args[8], 1; got != want {
		t.Fatalf("delete stream arg = %v, want %v", got, want)
	}
}

// 验证 payload 丢失时可选择保留 pending；期望返回 ErrMissingPayload，且不写 DLQ。
func TestRedisConsumerRunOnceCanKeepMissingPayloadPending(t *testing.T) {
	client := &fakeConsumerClient{
		streams: []redis.XStream{
			{
				Stream: "redq:{email:0}:stream",
				Messages: []redis.XMessage{
					{ID: "1-0", Values: map[string]interface{}{"task_id": "task-1"}},
				},
			},
		},
	}
	consumer, err := NewConsumer(client, &recordingHandler{}, ConsumerOptions{
		Namespace:      "redq",
		Queue:          queueConfigForConsumerTest(),
		Group:          "workers",
		ConsumerName:   "consumer-1",
		PollInterval:   time.Second,
		MissingPayload: MissingPayloadKeepPending,
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(context.Background())
	if !errors.Is(err, ErrMissingPayload) {
		t.Fatalf("RunOnce error = %v, want %v", err, ErrMissingPayload)
	}
	if handled != 0 {
		t.Fatalf("handled = %d, want 0", handled)
	}
	if len(client.evals) != 0 {
		t.Fatalf("evals = %d, want 0", len(client.evals))
	}
}

// 验证 Consumer Group 已存在时可以继续消费；期望 BUSYGROUP 被视为幂等成功。
func TestRedisConsumerRunOnceIgnoresBusyGroup(t *testing.T) {
	client := &fakeConsumerClient{
		groupCreateErr: errors.New("BUSYGROUP Consumer Group name already exists"),
		readErr:        redis.Nil,
	}
	consumer, err := NewConsumer(client, handlerFunc(func(context.Context, *Task) error {
		return nil
	}), ConsumerOptions{
		Queue:        queueConfigForConsumerTest(),
		Group:        "workers",
		ConsumerName: "consumer-1",
		PollInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if handled != 0 {
		t.Fatalf("handled = %d, want 0", handled)
	}
}

// 验证 pending 消息恢复；期望通过 XAUTOCLAIM 认领 stale pending 消息，并复用正常成功消费与 payload cleanup 路径。
func TestRedisConsumerRecoverPendingOnce(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	encoded, err := encodeTaskEnvelope(Task{
		ID:          "task-1",
		Queue:       "email",
		Payload:     []byte("payload"),
		RunAt:       now,
		MaxAttempts: 3,
	}, 0, now)
	if err != nil {
		t.Fatalf("encodeTaskEnvelope returned error: %v", err)
	}

	handler := &recordingHandler{}
	client := &fakeConsumerClient{
		claimed: []redis.XMessage{
			{
				ID: "1-0",
				Values: map[string]interface{}{
					"task_id": "task-1",
				},
			},
		},
		claimNext: "0-0",
		payloads: map[string]string{
			"task-1": string(encoded),
		},
	}
	consumer, err := NewConsumer(client, handler, ConsumerOptions{
		Namespace:      "redq",
		Queue:          queueConfigForConsumerTest(),
		Group:          "workers",
		ConsumerName:   "consumer-1",
		ReadCount:      10,
		PollInterval:   time.Second,
		PendingMinIdle: time.Minute,
		RecoveryCount:  5,
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	recovered, err := consumer.RecoverPendingOnce(context.Background())
	if err != nil {
		t.Fatalf("RecoverPendingOnce returned error: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("recovered = %d, want 1", recovered)
	}
	if len(handler.tasks) != 1 {
		t.Fatalf("handled tasks = %d, want 1", len(handler.tasks))
	}
	if len(client.acks) != 0 {
		t.Fatalf("direct acks = %d, want 0", len(client.acks))
	}
	if len(client.evals) != 1 {
		t.Fatalf("evals = %d, want 1", len(client.evals))
	}
	if client.evals[0].script != lua.AckTask {
		t.Fatal("recover success should use ack and cleanup script")
	}
	if len(client.claims) != 1 {
		t.Fatalf("claims = %d, want 1", len(client.claims))
	}
	claim := client.claims[0]
	if claim.Stream != "redq:{email:0}:stream" {
		t.Fatalf("claim stream = %q, want redq:{email:0}:stream", claim.Stream)
	}
	if claim.MinIdle != time.Minute {
		t.Fatalf("claim min idle = %s, want %s", claim.MinIdle, time.Minute)
	}
	if claim.Count != 5 {
		t.Fatalf("claim count = %d, want 5", claim.Count)
	}
}

func queueConfigForConsumerTest() QueueConfig {
	return QueueConfig{
		Name:            "email",
		Shards:          1,
		MaxPayloadBytes: 1024,
		DefaultAttempts: 3,
	}
}

type recordingHandler struct {
	mu    sync.Mutex
	tasks []Task
}

func (h *recordingHandler) Handle(_ context.Context, task *Task) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tasks = append(h.tasks, *task)
	return nil
}

type handlerFunc func(context.Context, *Task) error

func (f handlerFunc) Handle(ctx context.Context, task *Task) error {
	return f(ctx, task)
}

type blockingHandler struct {
	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	current int
	max     int
}

func newBlockingHandler(capacity int) *blockingHandler {
	return &blockingHandler{
		started: make(chan struct{}, capacity),
		release: make(chan struct{}),
	}
}

func (h *blockingHandler) Handle(context.Context, *Task) error {
	h.mu.Lock()
	h.current++
	if h.current > h.max {
		h.max = h.current
	}
	h.mu.Unlock()

	h.started <- struct{}{}
	<-h.release

	h.mu.Lock()
	h.current--
	h.mu.Unlock()
	return nil
}

func (h *blockingHandler) maxConcurrent() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.max
}

type fakeConsumerClient struct {
	mu             sync.Mutex
	groupCreateErr error
	streams        []redis.XStream
	readErr        error
	claimed        []redis.XMessage
	claimNext      string
	claimErr       error
	claims         []redis.XAutoClaimArgs
	payloads       map[string]string
	acks           []ackCall
	groupCreates   []groupCreateCall
	evals          []evalCall
	evalValue      int64
	evalValueSet   bool
	evalErr        error
}

type groupCreateCall struct {
	stream string
	group  string
	start  string
}

type ackCall struct {
	stream string
	group  string
	id     string
}

func (c *fakeConsumerClient) XGroupCreateMkStream(ctx context.Context, stream, group, start string) *redis.StatusCmd {
	c.mu.Lock()
	c.groupCreates = append(c.groupCreates, groupCreateCall{
		stream: stream,
		group:  group,
		start:  start,
	})
	groupCreateErr := c.groupCreateErr
	c.mu.Unlock()

	cmd := redis.NewStatusCmd(ctx)
	if groupCreateErr != nil {
		cmd.SetErr(groupCreateErr)
		return cmd
	}
	cmd.SetVal("OK")
	return cmd
}

func (c *fakeConsumerClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	c.mu.Lock()
	c.evals = append(c.evals, evalCall{
		script: script,
		keys:   append([]string(nil), keys...),
		args:   append([]interface{}(nil), args...),
	})
	evalErr := c.evalErr
	value := int64(1)
	if c.evalValueSet {
		value = c.evalValue
	}
	c.mu.Unlock()

	cmd := redis.NewCmd(ctx)
	if evalErr != nil {
		cmd.SetErr(evalErr)
		return cmd
	}
	cmd.SetVal(value)
	return cmd
}

func (c *fakeConsumerClient) XReadGroup(ctx context.Context, args *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	c.mu.Lock()
	streams := c.streams
	readErr := c.readErr
	c.mu.Unlock()

	if readErr != nil {
		return redis.NewXStreamSliceCmdResult(nil, readErr)
	}
	return redis.NewXStreamSliceCmdResult(streams, nil)
}

func (c *fakeConsumerClient) XAutoClaim(ctx context.Context, args *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	c.mu.Lock()
	c.claims = append(c.claims, *args)
	claimErr := c.claimErr
	claimNext := c.claimNext
	claimed := c.claimed
	c.mu.Unlock()

	cmd := redis.NewXAutoClaimCmd(ctx)
	if claimErr != nil {
		cmd.SetErr(claimErr)
		return cmd
	}
	next := claimNext
	if next == "" {
		next = "0-0"
	}
	cmd.SetVal(claimed, next)
	return cmd
}

func (c *fakeConsumerClient) HGet(ctx context.Context, _ string, field string) *redis.StringCmd {
	cmd := redis.NewStringCmd(ctx)
	c.mu.Lock()
	value, ok := c.payloads[field]
	c.mu.Unlock()
	if !ok {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	cmd.SetVal(value)
	return cmd
}

func (c *fakeConsumerClient) XAck(ctx context.Context, stream, group string, ids ...string) *redis.IntCmd {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		c.acks = append(c.acks, ackCall{
			stream: stream,
			group:  group,
			id:     id,
		})
	}

	cmd := redis.NewIntCmd(ctx)
	cmd.SetVal(int64(len(ids)))
	return cmd
}
