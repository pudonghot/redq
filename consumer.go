package redq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pudonghot/redq/internal/lua"
	"github.com/pudonghot/redq/internal/rediskey"
)

const (
	DefaultConsumerGroup        = "default"
	DefaultConsumerReadCount    = 10
	DefaultConsumerPollInterval = 200 * time.Millisecond
	DefaultConsumerConcurrency  = 1
	DefaultPendingMinIdle       = 30 * time.Second
)

// Handler 是业务处理入口；实现方必须保证幂等。
type Handler interface {
	Handle(ctx context.Context, task *Task) error
}

// Consumer 表示消费端运行入口。
type Consumer interface {
	Start(ctx context.Context) error
}

// ConsumerClient 是 Consumer 需要的最小 Redis 能力，便于单元测试替换。
type ConsumerClient interface {
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd
	XGroupCreateMkStream(ctx context.Context, stream, group, start string) *redis.StatusCmd
	XReadGroup(ctx context.Context, args *redis.XReadGroupArgs) *redis.XStreamSliceCmd
	XAutoClaim(ctx context.Context, args *redis.XAutoClaimArgs) *redis.XAutoClaimCmd
	HGet(ctx context.Context, key, field string) *redis.StringCmd
}

// ConsumerOptions 配置 Consumer Group、读取批量、并发、pending recovery、重试、payload cleanup、Stream retention 和 payload 缺失策略。
type ConsumerOptions struct {
	Namespace       string
	Queue           QueueConfig
	Group           string
	ConsumerName    string
	ReadCount       int
	Concurrency     int
	PollInterval    time.Duration
	PendingMinIdle  time.Duration
	RecoveryCount   int
	RetryPolicy     RetryPolicy
	PayloadCleanup  PayloadCleanupPolicy
	StreamRetention StreamRetentionPolicy
	MissingPayload  MissingPayloadPolicy
	Now             func() time.Time
}

// DefaultConsumerOptions 返回 Consumer 默认配置。
func DefaultConsumerOptions(queue string) ConsumerOptions {
	return ConsumerOptions{
		Namespace:       DefaultNamespace,
		Queue:           DefaultQueueConfig(queue),
		Group:           DefaultConsumerGroup,
		ReadCount:       DefaultConsumerReadCount,
		Concurrency:     DefaultConsumerConcurrency,
		PollInterval:    DefaultConsumerPollInterval,
		PendingMinIdle:  DefaultPendingMinIdle,
		RecoveryCount:   DefaultConsumerReadCount,
		RetryPolicy:     FixedRetryPolicy{Interval: DefaultRetryInterval},
		PayloadCleanup:  PayloadCleanupOnSuccess,
		StreamRetention: StreamRetentionDeleteOnAck,
		MissingPayload:  MissingPayloadMoveToDLQ,
		Now:             time.Now,
	}
}

// RedisConsumer 是基于 Redis Stream Consumer Group 的消费端实现。
type RedisConsumer struct {
	client          ConsumerClient
	handler         Handler
	queue           QueueConfig
	group           string
	consumer        string
	readCount       int
	concurrency     int
	poll            time.Duration
	pendingIdle     time.Duration
	recoveryCount   int
	retryPolicy     RetryPolicy
	payloadCleanup  PayloadCleanupPolicy
	streamRetention StreamRetentionPolicy
	missingPayload  MissingPayloadPolicy
	now             func() time.Time
	keyBuilder      rediskey.Builder
	groupsReady     bool
}

// NewConsumer 创建 RedisConsumer。
func NewConsumer(client ConsumerClient, handler Handler, options ConsumerOptions) (*RedisConsumer, error) {
	if client == nil {
		return nil, ValidationError{Field: "consumer.client", Reason: "must not be nil"}
	}
	if handler == nil {
		return nil, ValidationError{Field: "consumer.handler", Reason: "must not be nil"}
	}

	options = options.withDefaults()
	if options.ConsumerName == "" {
		id, err := NewUUID()
		if err != nil {
			return nil, fmt.Errorf("redq: generate consumer name: %w", err)
		}
		options.ConsumerName = id
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}

	return &RedisConsumer{
		client:          client,
		handler:         handler,
		queue:           options.Queue,
		group:           options.Group,
		consumer:        options.ConsumerName,
		readCount:       options.ReadCount,
		concurrency:     options.Concurrency,
		poll:            options.PollInterval,
		pendingIdle:     options.PendingMinIdle,
		recoveryCount:   options.RecoveryCount,
		retryPolicy:     options.RetryPolicy,
		payloadCleanup:  options.PayloadCleanup.effective(),
		streamRetention: options.StreamRetention.effective(),
		missingPayload:  options.MissingPayload.effective(),
		now:             options.Now,
		keyBuilder:      rediskey.NewBuilder(options.Namespace),
	}, nil
}

// Start 持续运行普通消费和 pending recovery，直到 ctx 结束。
func (c *RedisConsumer) Start(ctx context.Context) error {
	for {
		if _, err := c.RunOnce(ctx); err != nil {
			return err
		}
		if _, err := c.RecoverPendingOnce(ctx); err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(c.poll):
		}
	}
}

// RunOnce 执行一轮普通 Stream 消费，返回本轮成功处理的消息数。
func (c *RedisConsumer) RunOnce(ctx context.Context) (int, error) {
	if err := c.ensureGroups(ctx); err != nil {
		return 0, err
	}

	handled := 0
	for shard := 0; shard < c.queue.Shards; shard++ {
		count, err := c.consumeShard(ctx, shard)
		if err != nil {
			return handled, err
		}
		handled += count
	}
	return handled, nil
}

// RecoverPendingOnce 执行一轮 pending 消息恢复，返回本轮成功恢复并处理的消息数。
func (c *RedisConsumer) RecoverPendingOnce(ctx context.Context) (int, error) {
	if err := c.ensureGroups(ctx); err != nil {
		return 0, err
	}

	recovered := 0
	for shard := 0; shard < c.queue.Shards; shard++ {
		count, err := c.recoverShard(ctx, shard)
		if err != nil {
			return recovered, err
		}
		recovered += count
	}
	return recovered, nil
}

func (c *RedisConsumer) ensureGroups(ctx context.Context) error {
	if c.groupsReady {
		return nil
	}

	for shard := 0; shard < c.queue.Shards; shard++ {
		keys, err := c.keyBuilder.ForShard(c.queue.Name, shard)
		if err != nil {
			return err
		}
		err = c.client.XGroupCreateMkStream(ctx, keys.Stream, c.group, "0").Err()
		if err != nil && !isBusyGroupError(err) {
			return fmt.Errorf("redq: create consumer group: %w", err)
		}
	}

	c.groupsReady = true
	return nil
}

func (c *RedisConsumer) consumeShard(ctx context.Context, shard int) (int, error) {
	keys, err := c.keyBuilder.ForShard(c.queue.Name, shard)
	if err != nil {
		return 0, err
	}

	streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    c.group,
		Consumer: c.consumer,
		Streams:  []string{keys.Stream, ">"},
		Count:    int64(c.readCount),
	}).Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("redq: read consumer group: %w", err)
	}

	handled := 0
	for _, stream := range streams {
		count, err := c.handleMessages(ctx, keys, shard, stream.Messages)
		if err != nil {
			return handled + count, err
		}
		handled += count
	}
	return handled, nil
}

func (c *RedisConsumer) recoverShard(ctx context.Context, shard int) (int, error) {
	keys, err := c.keyBuilder.ForShard(c.queue.Name, shard)
	if err != nil {
		return 0, err
	}

	start := "0-0"
	recovered := 0
	for {
		messages, nextStart, err := c.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   keys.Stream,
			Group:    c.group,
			Consumer: c.consumer,
			MinIdle:  c.pendingIdle,
			Start:    start,
			Count:    int64(c.recoveryCount),
		}).Result()
		if errors.Is(err, redis.Nil) {
			return recovered, nil
		}
		if err != nil {
			return recovered, fmt.Errorf("redq: reclaim pending messages: %w", err)
		}

		count, err := c.handleMessages(ctx, keys, shard, messages)
		if err != nil {
			return recovered + count, err
		}
		recovered += count

		if nextStart == "0-0" || len(messages) == 0 {
			return recovered, nil
		}
		start = nextStart
	}
}

func (c *RedisConsumer) handleMessages(ctx context.Context, keys rediskey.ShardKeys, shard int, messages []redis.XMessage) (int, error) {
	if c.concurrency <= 1 || len(messages) <= 1 {
		handled := 0
		for _, message := range messages {
			if err := c.handleMessage(ctx, keys, shard, message); err != nil {
				if errors.Is(err, ErrStaleMessage) {
					continue
				}
				return handled, err
			}
			handled++
		}
		return handled, nil
	}

	limit := c.concurrency
	if limit > len(messages) {
		limit = len(messages)
	}

	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	var mu sync.Mutex
	handled := 0
	var firstErr error

	for _, message := range messages {
		sem <- struct{}{}
		wg.Add(1)
		go func(message redis.XMessage) {
			defer wg.Done()
			defer func() { <-sem }()

			err := c.handleMessage(ctx, keys, shard, message)

			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if errors.Is(err, ErrStaleMessage) {
					return
				}
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			handled++
		}(message)
	}

	wg.Wait()
	return handled, firstErr
}

func (c *RedisConsumer) handleMessage(ctx context.Context, keys rediskey.ShardKeys, shard int, message redis.XMessage) error {
	taskID, err := messageTaskID(message)
	if err != nil {
		return err
	}

	encoded, err := c.client.HGet(ctx, keys.Payload, taskID).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return c.handleMissingPayload(ctx, keys, shard, message.ID, taskID)
		}
		return fmt.Errorf("redq: load task payload: %w", err)
	}

	task, err := decodeTaskEnvelope(encoded)
	if err != nil {
		return fmt.Errorf("redq: decode task payload: %w", err)
	}

	if err := c.handler.Handle(ctx, &task); err != nil {
		return c.handleFailure(ctx, keys, shard, message.ID, task, err)
	}

	return c.ackSuccess(ctx, keys, message.ID, taskID)
}

func (c *RedisConsumer) ackSuccess(ctx context.Context, keys rediskey.ShardKeys, messageID string, taskID string) error {
	value, err := c.client.Eval(
		ctx,
		lua.AckTask,
		[]string{keys.Payload, keys.Stream},
		taskID,
		c.group,
		c.consumer,
		messageID,
		intFlag(c.payloadCleanup == PayloadCleanupOnSuccess),
		intFlag(c.streamRetention.deleteOnAck()),
	).Int64()
	if err != nil {
		return fmt.Errorf("redq: ack task and delete payload: %w", err)
	}
	if value == 0 {
		return ErrStaleMessage
	}
	return nil
}

func (c *RedisConsumer) handleMissingPayload(ctx context.Context, keys rediskey.ShardKeys, shard int, messageID string, taskID string) error {
	if c.missingPayload == MissingPayloadKeepPending {
		return fmt.Errorf("redq: load task payload: %w", ErrMissingPayload)
	}

	now := c.now()
	value, err := c.client.Eval(
		ctx,
		lua.MoveMissingPayloadToDLQ,
		[]string{keys.DLQ, keys.Stream},
		taskID,
		c.queue.Name,
		shard,
		c.group,
		c.consumer,
		messageID,
		ErrMissingPayload.Error(),
		now.UnixMilli(),
		intFlag(c.streamRetention.deleteOnAck()),
	).Int64()
	if err != nil {
		return fmt.Errorf("redq: move missing payload task to dlq: %w", err)
	}
	if value == 0 {
		return ErrStaleMessage
	}
	return nil
}

func (c *RedisConsumer) handleFailure(ctx context.Context, keys rediskey.ShardKeys, shard int, messageID string, task Task, cause error) error {
	nextAttempt := task.Attempt + 1
	task.Attempt = nextAttempt
	task.LastError = cause.Error()

	if nextAttempt >= task.EffectiveMaxAttempts() {
		return c.moveToDLQ(ctx, keys, shard, messageID, task, cause)
	}
	return c.retryTask(ctx, keys, shard, messageID, task)
}

func (c *RedisConsumer) retryTask(ctx context.Context, keys rediskey.ShardKeys, shard int, messageID string, task Task) error {
	nextRunAt := c.nextRunAt(task.Attempt)
	task.RunAt = nextRunAt

	encoded, err := encodeTaskEnvelope(task, shard, c.now())
	if err != nil {
		return fmt.Errorf("redq: encode retry task: %w", err)
	}

	value, err := c.client.Eval(
		ctx,
		lua.RetryTask,
		[]string{keys.Payload, keys.Delay, keys.Stream},
		task.ID,
		nextRunAt.UnixMilli(),
		string(encoded),
		c.group,
		c.consumer,
		messageID,
		intFlag(c.streamRetention.deleteOnAck()),
	).Int64()
	if err != nil {
		return fmt.Errorf("redq: retry task: %w", err)
	}
	if value == 0 {
		return ErrStaleMessage
	}
	return nil
}

func (c *RedisConsumer) moveToDLQ(ctx context.Context, keys rediskey.ShardKeys, shard int, messageID string, task Task, cause error) error {
	now := c.now()
	encoded, err := encodeTaskEnvelope(task, shard, now)
	if err != nil {
		return fmt.Errorf("redq: encode dlq task: %w", err)
	}

	value, err := c.client.Eval(
		ctx,
		lua.MoveToDLQ,
		[]string{keys.Payload, keys.DLQ, keys.Stream},
		task.ID,
		string(encoded),
		c.group,
		c.consumer,
		messageID,
		cause.Error(),
		now.UnixMilli(),
		intFlag(c.streamRetention.deleteOnAck()),
	).Int64()
	if err != nil {
		return fmt.Errorf("redq: move task to dlq: %w", err)
	}
	if value == 0 {
		return ErrStaleMessage
	}
	return nil
}

func (c *RedisConsumer) nextRunAt(attempt int) time.Time {
	return c.now().Add(c.retryPolicy.NextDelay(attempt))
}

func messageTaskID(message redis.XMessage) (string, error) {
	raw, ok := message.Values["task_id"]
	if !ok {
		return "", ValidationError{Field: "stream.task_id", Reason: "missing"}
	}
	taskID, ok := raw.(string)
	if !ok || taskID == "" {
		return "", ValidationError{Field: "stream.task_id", Reason: "must be a non-empty string"}
	}
	return taskID, nil
}

func isBusyGroupError(err error) bool {
	return strings.Contains(err.Error(), "BUSYGROUP")
}

func (o ConsumerOptions) Validate() error {
	if err := ValidateName("namespace", o.Namespace); err != nil {
		return err
	}
	if err := o.Queue.Validate(); err != nil {
		return err
	}
	if o.Group == "" {
		return ValidationError{Field: "consumer.group", Reason: "must not be empty"}
	}
	if o.ConsumerName == "" {
		return ValidationError{Field: "consumer.name", Reason: "must not be empty"}
	}
	if o.ReadCount <= 0 {
		return ValidationError{Field: "consumer.read_count", Reason: "must be greater than 0"}
	}
	if o.Concurrency <= 0 {
		return ValidationError{Field: "consumer.concurrency", Reason: "must be greater than 0"}
	}
	if o.PollInterval <= 0 {
		return ValidationError{Field: "consumer.poll_interval", Reason: "must be greater than 0"}
	}
	if o.PendingMinIdle <= 0 {
		return ValidationError{Field: "consumer.pending_min_idle", Reason: "must be greater than 0"}
	}
	if o.RecoveryCount <= 0 {
		return ValidationError{Field: "consumer.recovery_count", Reason: "must be greater than 0"}
	}
	if o.RetryPolicy == nil {
		return ValidationError{Field: "consumer.retry_policy", Reason: "must not be nil"}
	}
	if !o.PayloadCleanup.valid() {
		return ValidationError{Field: "consumer.payload_cleanup", Reason: "contains an unsupported value"}
	}
	if !o.StreamRetention.valid() {
		return ValidationError{Field: "consumer.stream_retention", Reason: "contains an unsupported value"}
	}
	if !o.MissingPayload.valid() {
		return ValidationError{Field: "consumer.missing_payload", Reason: "contains an unsupported value"}
	}
	if o.Now == nil {
		return ValidationError{Field: "consumer.now", Reason: "must not be nil"}
	}
	return nil
}

func (o ConsumerOptions) withDefaults() ConsumerOptions {
	if o.Namespace == "" {
		o.Namespace = DefaultNamespace
	}
	if o.Queue.Name == "" {
		o.Queue.Name = DefaultQueueName
	}
	if o.Queue.Shards == 0 {
		o.Queue.Shards = DefaultShardCount
	}
	if o.Queue.MaxPayloadBytes == 0 {
		o.Queue.MaxPayloadBytes = DefaultMaxPayloadBytes
	}
	if o.Queue.DefaultAttempts == 0 {
		o.Queue.DefaultAttempts = DefaultMaxAttempts
	}
	if o.Group == "" {
		o.Group = DefaultConsumerGroup
	}
	if o.ReadCount == 0 {
		o.ReadCount = DefaultConsumerReadCount
	}
	if o.Concurrency == 0 {
		o.Concurrency = DefaultConsumerConcurrency
	}
	if o.PollInterval == 0 {
		o.PollInterval = DefaultConsumerPollInterval
	}
	if o.PendingMinIdle == 0 {
		o.PendingMinIdle = DefaultPendingMinIdle
	}
	if o.RecoveryCount == 0 {
		o.RecoveryCount = o.ReadCount
	}
	if o.RetryPolicy == nil {
		o.RetryPolicy = FixedRetryPolicy{Interval: DefaultRetryInterval}
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

func intFlag(value bool) int {
	if value {
		return 1
	}
	return 0
}
