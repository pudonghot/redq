package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pudonghot/redq"
	"github.com/pudonghot/redq/internal/rediskey"
)

// 集成验证 Producer 入队；期望真实 Redis 中 delay ZSet 有正确 score，payload hash 有对应 envelope。
func TestProducerEnqueueRedis(t *testing.T) {
	ctx, client := integrationRedisClient(t)

	namespace := integrationNamespace()
	runAt := time.UnixMilli(1700000000000)
	producer, err := redq.NewProducer(client, redq.ProducerOptions{
		Namespace: namespace,
		Queue: redq.QueueConfig{
			Name:            "email",
			Shards:          4,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 3,
		},
		IDGenerator: func() (string, error) {
			return "task-integration-1", nil
		},
		Now: func() time.Time {
			return time.UnixMilli(1699999999000)
		},
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	result, err := producer.Enqueue(ctx, redq.Task{
		Payload: []byte(`{"kind":"integration"}`),
		RunAt:   runAt,
	})
	if err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	keys, err := rediskey.NewBuilder(namespace).ForShard("email", result.Shard)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}
	t.Cleanup(func() {
		client.Del(ctx, keys.Delay, keys.Payload)
	})

	score, err := client.ZScore(ctx, keys.Delay, result.TaskID).Result()
	if err != nil {
		t.Fatalf("ZScore returned error: %v", err)
	}
	if int64(score) != runAt.UnixMilli() {
		t.Fatalf("score = %.0f, want %d", score, runAt.UnixMilli())
	}

	payload, err := client.HGet(ctx, keys.Payload, result.TaskID).Result()
	if err != nil {
		t.Fatalf("HGet returned error: %v", err)
	}
	if payload == "" {
		t.Fatal("payload should not be empty")
	}
}

// 集成验证 Producer 取消未到期任务；期望真实 Redis 中 delay ZSet 和 payload hash 都被清理。
func TestProducerCancelRedis(t *testing.T) {
	ctx, client := integrationRedisClient(t)

	namespace := integrationNamespace()
	runAt := time.Now().Add(time.Hour)
	producer, err := redq.NewProducer(client, redq.ProducerOptions{
		Namespace: namespace,
		Queue: redq.QueueConfig{
			Name:            "email",
			Shards:          4,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 3,
		},
		IDGenerator: func() (string, error) {
			return "task-cancel-redis-1", nil
		},
		Now: time.Now,
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	enqueued, err := producer.Enqueue(ctx, redq.Task{
		Payload: []byte(`{"kind":"cancel"}`),
		RunAt:   runAt,
	})
	if err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	keys, err := rediskey.NewBuilder(namespace).ForShard("email", enqueued.Shard)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}
	t.Cleanup(func() {
		client.Del(ctx, keys.Delay, keys.Payload)
	})

	result, err := producer.Cancel(ctx, enqueued.TaskID)
	if err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	if !result.Canceled {
		t.Fatal("canceled = false, want true")
	}
	if result.TaskID != enqueued.TaskID {
		t.Fatalf("task id = %q, want %q", result.TaskID, enqueued.TaskID)
	}
	if result.Shard != enqueued.Shard {
		t.Fatalf("shard = %d, want %d", result.Shard, enqueued.Shard)
	}

	_, err = client.ZScore(ctx, keys.Delay, enqueued.TaskID).Result()
	if !errors.Is(err, redis.Nil) {
		t.Fatalf("ZScore error = %v, want redis.Nil after cancel", err)
	}

	_, err = client.HGet(ctx, keys.Payload, enqueued.TaskID).Result()
	if !errors.Is(err, redis.Nil) {
		t.Fatalf("HGet error = %v, want redis.Nil after cancel", err)
	}
}

// 集成验证已进入 Stream 的任务不能被 Cancel 删除；期望返回 false，并保留 Stream entry 和 payload。
func TestProducerCancelDoesNotDeleteStreamTaskRedis(t *testing.T) {
	ctx, client := integrationRedisClient(t)

	namespace := integrationNamespace()
	queue := redq.QueueConfig{
		Name:            "email",
		Shards:          1,
		MaxPayloadBytes: 1024,
		DefaultAttempts: 3,
	}
	producer, err := redq.NewProducer(client, redq.ProducerOptions{
		Namespace: namespace,
		Queue:     queue,
		IDGenerator: func() (string, error) {
			return "task-cancel-stream-1", nil
		},
		Now: time.Now,
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	enqueued, err := producer.Enqueue(ctx, redq.Task{
		Payload: []byte(`{"kind":"cancel-stream"}`),
		RunAt:   time.UnixMilli(1700000000000),
	})
	if err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	keys, err := rediskey.NewBuilder(namespace).ForShard(queue.Name, enqueued.Shard)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}
	t.Cleanup(func() {
		client.Del(ctx, keys.Delay, keys.Payload, keys.Stream, keys.Lease)
	})

	scheduler, err := redq.NewScheduler(client, redq.SchedulerOptions{
		Namespace:       namespace,
		Queue:           queue,
		InstanceID:      "scheduler-cancel-stream-1",
		BatchSize:       10,
		TickInterval:    time.Second,
		LeaseTTL:        10 * time.Second,
		ShutdownTimeout: time.Second,
		Now: func() time.Time {
			return time.UnixMilli(1700000001000)
		},
	})
	if err != nil {
		t.Fatalf("NewScheduler returned error: %v", err)
	}

	if moved, err := scheduler.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	} else if moved != 1 {
		t.Fatalf("moved = %d, want 1", moved)
	}

	result, err := producer.Cancel(ctx, enqueued.TaskID)
	if err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	if result.Canceled {
		t.Fatal("canceled = true, want false for task already in stream")
	}

	streamLen, err := client.XLen(ctx, keys.Stream).Result()
	if err != nil {
		t.Fatalf("XLen returned error: %v", err)
	}
	if streamLen != 1 {
		t.Fatalf("stream length = %d, want 1", streamLen)
	}

	payload, err := client.HGet(ctx, keys.Payload, enqueued.TaskID).Result()
	if err != nil {
		t.Fatalf("HGet returned error: %v", err)
	}
	if payload == "" {
		t.Fatal("payload should not be empty")
	}
}

// 集成验证 Scheduler 调度；期望到期任务从 delay ZSet 删除，并写入 Redis Stream。
func TestSchedulerMovesDueTaskRedis(t *testing.T) {
	ctx, client := integrationRedisClient(t)

	namespace := integrationNamespace()
	runAt := time.UnixMilli(1700000000000)
	producer, err := redq.NewProducer(client, redq.ProducerOptions{
		Namespace: namespace,
		Queue: redq.QueueConfig{
			Name:            "email",
			Shards:          1,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 3,
		},
		IDGenerator: func() (string, error) {
			return "task-schedule-1", nil
		},
		Now: func() time.Time {
			return time.UnixMilli(1699999999000)
		},
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	result, err := producer.Enqueue(ctx, redq.Task{
		Payload: []byte(`{"kind":"scheduler"}`),
		RunAt:   runAt,
	})
	if err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	keys, err := rediskey.NewBuilder(namespace).ForShard("email", result.Shard)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}
	t.Cleanup(func() {
		client.Del(ctx, keys.Delay, keys.Payload, keys.Stream, keys.Lease)
	})

	scheduler, err := redq.NewScheduler(client, redq.SchedulerOptions{
		Namespace: namespace,
		Queue: redq.QueueConfig{
			Name:            "email",
			Shards:          1,
			MaxPayloadBytes: 1024,
			DefaultAttempts: 3,
		},
		InstanceID:      "scheduler-integration-1",
		BatchSize:       10,
		TickInterval:    time.Second,
		LeaseTTL:        10 * time.Second,
		ShutdownTimeout: time.Second,
		Now: func() time.Time {
			return time.UnixMilli(1700000001000)
		},
	})
	if err != nil {
		t.Fatalf("NewScheduler returned error: %v", err)
	}

	moved, err := scheduler.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	}
	if moved != 1 {
		t.Fatalf("moved = %d, want 1", moved)
	}

	_, err = client.ZScore(ctx, keys.Delay, result.TaskID).Result()
	if !errors.Is(err, redis.Nil) {
		t.Fatalf("ZScore error = %v, want redis.Nil", err)
	}

	streamLen, err := client.XLen(ctx, keys.Stream).Result()
	if err != nil {
		t.Fatalf("XLen returned error: %v", err)
	}
	if streamLen != 1 {
		t.Fatalf("stream length = %d, want 1", streamLen)
	}
}

// 集成验证 Producer -> Scheduler -> Consumer 成功链路；期望 Handler 收到任务，并且成功后 payload 被清理。
func TestProducerSchedulerConsumerRedis(t *testing.T) {
	ctx, client := integrationRedisClient(t)

	namespace := integrationNamespace()
	queue := redq.QueueConfig{
		Name:            "email",
		Shards:          1,
		MaxPayloadBytes: 1024,
		DefaultAttempts: 3,
	}
	producer, err := redq.NewProducer(client, redq.ProducerOptions{
		Namespace: namespace,
		Queue:     queue,
		IDGenerator: func() (string, error) {
			return "task-pipeline-1", nil
		},
		Now: func() time.Time {
			return time.UnixMilli(1699999999000)
		},
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	result, err := producer.Enqueue(ctx, redq.Task{
		Payload: []byte(`{"kind":"pipeline"}`),
		RunAt:   time.UnixMilli(1700000000000),
	})
	if err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	keys, err := rediskey.NewBuilder(namespace).ForShard("email", result.Shard)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}
	t.Cleanup(func() {
		client.Del(ctx, keys.Delay, keys.Payload, keys.Stream, keys.Lease)
	})

	scheduler, err := redq.NewScheduler(client, redq.SchedulerOptions{
		Namespace:       namespace,
		Queue:           queue,
		InstanceID:      "scheduler-pipeline-1",
		BatchSize:       10,
		TickInterval:    time.Second,
		LeaseTTL:        10 * time.Second,
		ShutdownTimeout: time.Second,
		Now: func() time.Time {
			return time.UnixMilli(1700000001000)
		},
	})
	if err != nil {
		t.Fatalf("NewScheduler returned error: %v", err)
	}

	if moved, err := scheduler.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	} else if moved != 1 {
		t.Fatalf("moved = %d, want 1", moved)
	}

	handler := &integrationHandler{}
	consumer, err := redq.NewConsumer(client, handler, redq.ConsumerOptions{
		Namespace:    namespace,
		Queue:        queue,
		Group:        "workers",
		ConsumerName: "consumer-pipeline-1",
		ReadCount:    10,
		PollInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(ctx)
	if err != nil {
		t.Fatalf("consumer RunOnce returned error: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1", handled)
	}
	if len(handler.tasks) != 1 {
		t.Fatalf("handler tasks = %d, want 1", len(handler.tasks))
	}
	if handler.tasks[0].ID != result.TaskID {
		t.Fatalf("handler task id = %q, want %q", handler.tasks[0].ID, result.TaskID)
	}
	_, err = client.HGet(ctx, keys.Payload, result.TaskID).Result()
	if !errors.Is(err, redis.Nil) {
		t.Fatalf("payload HGet error = %v, want redis.Nil after successful cleanup", err)
	}
	streamLen, err := client.XLen(ctx, keys.Stream).Result()
	if err != nil {
		t.Fatalf("XLen stream returned error: %v", err)
	}
	if streamLen != 0 {
		t.Fatalf("stream length = %d, want 0 after successful ack retention cleanup", streamLen)
	}
}

// 集成验证自动重试；期望 Handler 失败后任务重新进入 delay ZSet，attempt 增加并记录 last_error。
func TestConsumerRetryRedis(t *testing.T) {
	ctx, client := integrationRedisClient(t)

	namespace := integrationNamespace()
	queue := integrationQueueConfig(1)
	result, keys := enqueueAndScheduleIntegrationTask(t, ctx, client, namespace, queue, "task-retry-1", 3)

	now := time.UnixMilli(1700000002000)
	consumer, err := redq.NewConsumer(client, failingHandler("retry failed"), redq.ConsumerOptions{
		Namespace:    namespace,
		Queue:        queue,
		Group:        "workers",
		ConsumerName: "consumer-retry-1",
		ReadCount:    10,
		PollInterval: time.Second,
		RetryPolicy:  redq.FixedRetryPolicy{Interval: time.Minute},
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(ctx)
	if err != nil {
		t.Fatalf("consumer RunOnce returned error: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1", handled)
	}

	score, err := client.ZScore(ctx, keys.Delay, result.TaskID).Result()
	if err != nil {
		t.Fatalf("ZScore returned error: %v", err)
	}
	if int64(score) != now.Add(time.Minute).UnixMilli() {
		t.Fatalf("retry score = %.0f, want %d", score, now.Add(time.Minute).UnixMilli())
	}

	envelope := readIntegrationEnvelope(t, ctx, client, keys.Payload, result.TaskID)
	if envelope.Attempt != 1 {
		t.Fatalf("attempt = %d, want 1", envelope.Attempt)
	}
	if envelope.LastError != "retry failed" {
		t.Fatalf("last error = %q, want retry failed", envelope.LastError)
	}

	streamLen, err := client.XLen(ctx, keys.Stream).Result()
	if err != nil {
		t.Fatalf("XLen stream returned error: %v", err)
	}
	if streamLen != 0 {
		t.Fatalf("stream length = %d, want 0 after retry ack retention cleanup", streamLen)
	}
}

// 集成验证 DLQ 与批量 replay；期望耗尽重试后进入 DLQ，ListMessages 可查询，ReplayBatch 可重置任务并放回 delay ZSet。
func TestConsumerDLQAndReplayRedis(t *testing.T) {
	ctx, client := integrationRedisClient(t)

	namespace := integrationNamespace()
	queue := integrationQueueConfig(1)
	result, keys := enqueueAndScheduleIntegrationTask(t, ctx, client, namespace, queue, "task-dlq-1", 1)

	now := time.UnixMilli(1700000002000)
	consumer, err := redq.NewConsumer(client, failingHandler("dlq failed"), redq.ConsumerOptions{
		Namespace:    namespace,
		Queue:        queue,
		Group:        "workers",
		ConsumerName: "consumer-dlq-1",
		ReadCount:    10,
		PollInterval: time.Second,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(ctx)
	if err != nil {
		t.Fatalf("consumer RunOnce returned error: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1", handled)
	}

	dlqMessages, err := client.XRangeN(ctx, keys.DLQ, "-", "+", 1).Result()
	if err != nil {
		t.Fatalf("XRangeN DLQ returned error: %v", err)
	}
	if len(dlqMessages) != 1 {
		t.Fatalf("dlq messages = %d, want 1", len(dlqMessages))
	}
	streamLen, err := client.XLen(ctx, keys.Stream).Result()
	if err != nil {
		t.Fatalf("XLen stream returned error: %v", err)
	}
	if streamLen != 0 {
		t.Fatalf("stream length = %d, want 0 after DLQ ack retention cleanup", streamLen)
	}

	envelope := readIntegrationEnvelope(t, ctx, client, keys.Payload, result.TaskID)
	if envelope.Attempt != 1 {
		t.Fatalf("attempt = %d, want 1", envelope.Attempt)
	}
	if envelope.LastError != "dlq failed" {
		t.Fatalf("last error = %q, want dlq failed", envelope.LastError)
	}

	dlq, err := redq.NewDLQ(client, redq.DLQOptions{
		Namespace: namespace,
		Queue:     queue,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewDLQ returned error: %v", err)
	}

	listed, err := dlq.ListMessages(ctx, redq.DLQListOptions{
		Shard: 0,
		Count: 10,
	})
	if err != nil {
		t.Fatalf("ListMessages returned error: %v", err)
	}
	if len(listed) != 1 {
		t.Fatalf("listed DLQ messages = %d, want 1", len(listed))
	}
	if listed[0].ID != dlqMessages[0].ID {
		t.Fatalf("listed DLQ id = %q, want %q", listed[0].ID, dlqMessages[0].ID)
	}
	if listed[0].Task.ID != result.TaskID {
		t.Fatalf("listed task id = %q, want %q", listed[0].Task.ID, result.TaskID)
	}

	replayAt := time.UnixMilli(1700000010000)
	replayed, err := dlq.ReplayBatch(ctx, redq.DLQReplayBatchOptions{
		Shard: 0,
		Count: 10,
		RunAt: replayAt,
	})
	if err != nil {
		t.Fatalf("ReplayBatch returned error: %v", err)
	}
	if len(replayed) != 1 {
		t.Fatalf("replayed = %d, want 1", len(replayed))
	}
	if !replayed[0].Replayed {
		t.Fatal("replayed[0].Replayed = false, want true")
	}

	score, err := client.ZScore(ctx, keys.Delay, result.TaskID).Result()
	if err != nil {
		t.Fatalf("ZScore after replay returned error: %v", err)
	}
	if int64(score) != replayAt.UnixMilli() {
		t.Fatalf("replay score = %.0f, want %d", score, replayAt.UnixMilli())
	}

	envelope = readIntegrationEnvelope(t, ctx, client, keys.Payload, result.TaskID)
	if envelope.Attempt != 0 {
		t.Fatalf("attempt after replay = %d, want 0", envelope.Attempt)
	}
	if envelope.LastError != "" {
		t.Fatalf("last error after replay = %q, want empty", envelope.LastError)
	}

	dlqLen, err := client.XLen(ctx, keys.DLQ).Result()
	if err != nil {
		t.Fatalf("XLen DLQ returned error: %v", err)
	}
	if dlqLen != 0 {
		t.Fatalf("dlq length = %d, want 0", dlqLen)
	}
}

// 集成验证 payload 缺失恢复；期望 Consumer 不调用 Handler，ack 原消息并写入缺失 payload 的 DLQ tombstone。
func TestConsumerMissingPayloadMovesToDLQRedis(t *testing.T) {
	ctx, client := integrationRedisClient(t)

	namespace := integrationNamespace()
	queue := integrationQueueConfig(1)
	result, keys := enqueueAndScheduleIntegrationTask(t, ctx, client, namespace, queue, "task-missing-payload-1", 3)

	if removed, err := client.HDel(ctx, keys.Payload, result.TaskID).Result(); err != nil {
		t.Fatalf("HDel payload returned error: %v", err)
	} else if removed != 1 {
		t.Fatalf("removed payload fields = %d, want 1", removed)
	}

	handler := &integrationHandler{}
	now := time.UnixMilli(1700000002000)
	consumer, err := redq.NewConsumer(client, handler, redq.ConsumerOptions{
		Namespace:    namespace,
		Queue:        queue,
		Group:        "workers",
		ConsumerName: "consumer-missing-payload-1",
		ReadCount:    10,
		PollInterval: time.Second,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewConsumer returned error: %v", err)
	}

	handled, err := consumer.RunOnce(ctx)
	if err != nil {
		t.Fatalf("consumer RunOnce returned error: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1", handled)
	}
	if len(handler.tasks) != 0 {
		t.Fatalf("handler tasks = %d, want 0", len(handler.tasks))
	}

	streamLen, err := client.XLen(ctx, keys.Stream).Result()
	if err != nil {
		t.Fatalf("XLen stream returned error: %v", err)
	}
	if streamLen != 0 {
		t.Fatalf("stream length = %d, want 0 after missing payload isolation", streamLen)
	}

	dlqMessages, err := client.XRangeN(ctx, keys.DLQ, "-", "+", 1).Result()
	if err != nil {
		t.Fatalf("XRangeN DLQ returned error: %v", err)
	}
	if len(dlqMessages) != 1 {
		t.Fatalf("dlq messages = %d, want 1", len(dlqMessages))
	}
	if got, want := dlqMessages[0].Values["missing_payload"], "1"; got != want {
		t.Fatalf("missing_payload = %v, want %v", got, want)
	}
	if got, want := dlqMessages[0].Values["error"], redq.ErrMissingPayload.Error(); got != want {
		t.Fatalf("error = %v, want %v", got, want)
	}
	if got, want := dlqMessages[0].Values["failed_at_unix_milli"], "1700000002000"; got != want {
		t.Fatalf("failed_at = %v, want %v", got, want)
	}
}

func integrationNamespace() string {
	return "dqtest" + time.Now().UTC().Format("20060102150405.000000000")
}

func integrationRedisClient(t *testing.T) (context.Context, redis.UniversalClient) {
	t.Helper()

	addr := os.Getenv("DELAYQUEUE_REDIS_ADDR")
	if addr == "" {
		t.Skip("set DELAYQUEUE_REDIS_ADDR to run Redis integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)

	client := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:    []string{addr},
		Password: os.Getenv("DELAYQUEUE_REDIS_PASSWORD"),
	})
	t.Cleanup(func() {
		_ = client.Close()
	})

	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("Redis PING failed: %v", err)
	}
	return ctx, client
}

func integrationQueueConfig(shards int) redq.QueueConfig {
	return redq.QueueConfig{
		Name:            "email",
		Shards:          shards,
		MaxPayloadBytes: 1024,
		DefaultAttempts: 3,
	}
}

func enqueueAndScheduleIntegrationTask(
	t *testing.T,
	ctx context.Context,
	client redis.UniversalClient,
	namespace string,
	queue redq.QueueConfig,
	taskID string,
	maxAttempts int,
) (*redq.EnqueueResult, rediskey.ShardKeys) {
	t.Helper()

	producer, err := redq.NewProducer(client, redq.ProducerOptions{
		Namespace: namespace,
		Queue:     queue,
		IDGenerator: func() (string, error) {
			return taskID, nil
		},
		Now: func() time.Time {
			return time.UnixMilli(1699999999000)
		},
	})
	if err != nil {
		t.Fatalf("NewProducer returned error: %v", err)
	}

	result, err := producer.Enqueue(ctx, redq.Task{
		Payload:     []byte(`{"kind":"failure"}`),
		RunAt:       time.UnixMilli(1700000000000),
		MaxAttempts: maxAttempts,
	})
	if err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	keys, err := rediskey.NewBuilder(namespace).ForShard(queue.Name, result.Shard)
	if err != nil {
		t.Fatalf("ForShard returned error: %v", err)
	}
	t.Cleanup(func() {
		client.Del(ctx, keys.Delay, keys.Payload, keys.Stream, keys.DLQ, keys.Lease, keys.Meta)
	})

	scheduler, err := redq.NewScheduler(client, redq.SchedulerOptions{
		Namespace:       namespace,
		Queue:           queue,
		InstanceID:      "scheduler-" + taskID,
		BatchSize:       10,
		TickInterval:    time.Second,
		LeaseTTL:        10 * time.Second,
		ShutdownTimeout: time.Second,
		Now: func() time.Time {
			return time.UnixMilli(1700000001000)
		},
	})
	if err != nil {
		t.Fatalf("NewScheduler returned error: %v", err)
	}

	if moved, err := scheduler.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce returned error: %v", err)
	} else if moved != 1 {
		t.Fatalf("moved = %d, want 1", moved)
	}

	return result, keys
}

type integrationEnvelope struct {
	Attempt        int    `json:"attempt"`
	LastError      string `json:"last_error"`
	RunAtUnixMilli int64  `json:"run_at_unix_milli"`
}

func readIntegrationEnvelope(t *testing.T, ctx context.Context, client redis.UniversalClient, key string, taskID string) integrationEnvelope {
	t.Helper()

	payload, err := client.HGet(ctx, key, taskID).Bytes()
	if err != nil {
		t.Fatalf("HGet payload returned error: %v", err)
	}

	var envelope integrationEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		t.Fatalf("unmarshal payload envelope: %v", err)
	}
	return envelope
}

type integrationHandler struct {
	tasks []redq.Task
}

func (h *integrationHandler) Handle(_ context.Context, task *redq.Task) error {
	h.tasks = append(h.tasks, *task)
	return nil
}

type failingHandler string

func (h failingHandler) Handle(context.Context, *redq.Task) error {
	return errors.New(string(h))
}
