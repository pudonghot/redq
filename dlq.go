package redq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pudonghot/redq/internal/lua"
	"github.com/pudonghot/redq/internal/rediskey"
)

var ErrDLQMessageNotFound = errors.New("redq: dlq message not found")

const DefaultDLQListCount = 100

// DLQClient 是 DLQ 管理 API 需要的最小 Redis 能力，便于单元测试替换。
type DLQClient interface {
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd
	XRangeN(ctx context.Context, stream, start, stop string, count int64) *redis.XMessageSliceCmd
	HGet(ctx context.Context, key, field string) *redis.StringCmd
}

// DLQOptions 配置 DLQ 管理器。
type DLQOptions struct {
	Namespace string
	Queue     QueueConfig
	Now       func() time.Time
}

// DefaultDLQOptions 返回 DLQ 管理器默认配置。
func DefaultDLQOptions(queue string) DLQOptions {
	return DLQOptions{
		Namespace: DefaultNamespace,
		Queue:     DefaultQueueConfig(queue),
		Now:       time.Now,
	}
}

// RedisDLQ 提供 DLQ 查询和 replay 能力。
type RedisDLQ struct {
	client     DLQClient
	queue      QueueConfig
	now        func() time.Time
	keyBuilder rediskey.Builder
}

// DLQMessage 表示一条可人工查看或重放的死信消息。
type DLQMessage struct {
	ID       string
	Task     Task
	Shard    int
	Error    string
	FailedAt time.Time
}

// DLQListOptions 配置 DLQ 查询范围。
type DLQListOptions struct {
	Shard int
	Start string
	Stop  string
	Count int64
}

// DLQReplayBatchOptions 配置 DLQ 批量 replay。
type DLQReplayBatchOptions struct {
	Shard int
	Start string
	Stop  string
	Count int64
	RunAt time.Time
}

// DLQReplayResult 表示一次 DLQ replay 的结果。
type DLQReplayResult struct {
	TaskID   string
	Queue    string
	Shard    int
	RunAt    time.Time
	Replayed bool
}

// NewDLQ 创建 RedisDLQ。
func NewDLQ(client DLQClient, options DLQOptions) (*RedisDLQ, error) {
	if client == nil {
		return nil, ValidationError{Field: "dlq.client", Reason: "must not be nil"}
	}

	options = options.withDefaults()
	if err := options.Validate(); err != nil {
		return nil, err
	}

	return &RedisDLQ{
		client:     client,
		queue:      options.Queue,
		now:        options.Now,
		keyBuilder: rediskey.NewBuilder(options.Namespace),
	}, nil
}

// ListMessages 查询指定 shard 的 DLQ 消息，并从 payload hash 还原 Task。
func (d *RedisDLQ) ListMessages(ctx context.Context, options DLQListOptions) ([]DLQMessage, error) {
	options = options.withDefaults()
	if err := options.Validate(); err != nil {
		return nil, err
	}

	keys, err := d.keyBuilder.ForShard(d.queue.Name, options.Shard)
	if err != nil {
		return nil, err
	}

	messages, err := d.client.XRangeN(ctx, keys.DLQ, options.Start, options.Stop, options.Count).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("redq: list dlq messages: %w", err)
	}

	result := make([]DLQMessage, 0, len(messages))
	for _, message := range messages {
		dlqMessage, err := d.decodeDLQMessage(ctx, keys, options.Shard, message)
		if err != nil {
			return nil, err
		}
		result = append(result, dlqMessage)
	}
	return result, nil
}

// ReplayBatch 批量重放指定范围内的 DLQ 消息。
func (d *RedisDLQ) ReplayBatch(ctx context.Context, options DLQReplayBatchOptions) ([]DLQReplayResult, error) {
	options = options.withDefaults()
	if err := options.Validate(); err != nil {
		return nil, err
	}
	runAt := options.RunAt
	if runAt.IsZero() {
		runAt = d.now()
	}

	messages, err := d.ListMessages(ctx, DLQListOptions{
		Shard: options.Shard,
		Start: options.Start,
		Stop:  options.Stop,
		Count: options.Count,
	})
	if err != nil {
		return nil, err
	}

	results := make([]DLQReplayResult, 0, len(messages))
	for _, message := range messages {
		result, err := d.ReplayMessage(ctx, options.Shard, message.ID, runAt)
		if err != nil {
			return results, err
		}
		results = append(results, *result)
	}
	return results, nil
}

// ReplayMessage 重放单条 DLQ 消息；默认会重置 Attempt 和 LastError。
func (d *RedisDLQ) ReplayMessage(ctx context.Context, shard int, dlqMessageID string, runAt time.Time) (*DLQReplayResult, error) {
	if shard < 0 {
		return nil, ValidationError{Field: "dlq.shard", Reason: "must be greater than or equal to 0"}
	}
	if dlqMessageID == "" {
		return nil, ValidationError{Field: "dlq.message_id", Reason: "must not be empty"}
	}
	if runAt.IsZero() {
		runAt = d.now()
	}

	keys, err := d.keyBuilder.ForShard(d.queue.Name, shard)
	if err != nil {
		return nil, err
	}

	messages, err := d.client.XRangeN(ctx, keys.DLQ, dlqMessageID, dlqMessageID, 1).Result()
	if err != nil {
		return nil, fmt.Errorf("redq: read dlq message: %w", err)
	}
	if len(messages) == 0 {
		return nil, ErrDLQMessageNotFound
	}

	taskID, err := messageTaskID(messages[0])
	if err != nil {
		return nil, err
	}

	encoded, err := d.client.HGet(ctx, keys.Payload, taskID).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) && isMissingPayloadDLQMessage(messages[0]) {
			return nil, ErrMissingPayload
		}
		return nil, fmt.Errorf("redq: load dlq payload: %w", err)
	}

	task, err := decodeTaskEnvelope(encoded)
	if err != nil {
		return nil, fmt.Errorf("redq: decode dlq payload: %w", err)
	}

	task.Attempt = 0
	task.LastError = ""
	task.RunAt = runAt

	replayedPayload, err := encodeTaskEnvelope(task, shard, d.now())
	if err != nil {
		return nil, fmt.Errorf("redq: encode replay task: %w", err)
	}

	value, err := d.client.Eval(
		ctx,
		lua.ReplayDLQTask,
		[]string{keys.Payload, keys.Delay, keys.DLQ},
		task.ID,
		runAt.UnixMilli(),
		string(replayedPayload),
		dlqMessageID,
	).Int64()
	if err != nil {
		return nil, fmt.Errorf("redq: replay dlq task: %w", err)
	}

	return &DLQReplayResult{
		TaskID:   task.ID,
		Queue:    task.Queue,
		Shard:    shard,
		RunAt:    runAt,
		Replayed: value == 1,
	}, nil
}

func (d *RedisDLQ) decodeDLQMessage(ctx context.Context, keys rediskey.ShardKeys, shard int, message redis.XMessage) (DLQMessage, error) {
	taskID, err := messageTaskID(message)
	if err != nil {
		return DLQMessage{}, err
	}

	encoded, err := d.client.HGet(ctx, keys.Payload, taskID).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) && isMissingPayloadDLQMessage(message) {
			return d.decodeMissingPayloadDLQMessage(shard, message)
		}
		return DLQMessage{}, fmt.Errorf("redq: load dlq payload: %w", err)
	}

	task, err := decodeTaskEnvelope(encoded)
	if err != nil {
		return DLQMessage{}, fmt.Errorf("redq: decode dlq payload: %w", err)
	}

	errorMessage := task.LastError
	if value, ok := messageString(message, "error"); ok {
		errorMessage = value
	}

	failedAt, err := dlqFailedAt(message)
	if err != nil {
		return DLQMessage{}, err
	}

	return DLQMessage{
		ID:       message.ID,
		Task:     task,
		Shard:    shard,
		Error:    errorMessage,
		FailedAt: failedAt,
	}, nil
}

func (d *RedisDLQ) decodeMissingPayloadDLQMessage(shard int, message redis.XMessage) (DLQMessage, error) {
	taskID, err := messageTaskID(message)
	if err != nil {
		return DLQMessage{}, err
	}

	errorMessage := ErrMissingPayload.Error()
	if value, ok := messageString(message, "error"); ok {
		errorMessage = value
	}

	failedAt, err := dlqFailedAt(message)
	if err != nil {
		return DLQMessage{}, err
	}

	return DLQMessage{
		ID: message.ID,
		Task: Task{
			ID:        taskID,
			Queue:     d.queue.Name,
			LastError: errorMessage,
		},
		Shard:    shard,
		Error:    errorMessage,
		FailedAt: failedAt,
	}, nil
}

func isMissingPayloadDLQMessage(message redis.XMessage) bool {
	value, ok := messageString(message, "missing_payload")
	return ok && value == "1"
}

func dlqFailedAt(message redis.XMessage) (time.Time, error) {
	if value, ok := messageString(message, "failed_at_unix_milli"); ok {
		unixMilli, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return time.Time{}, ValidationError{Field: "dlq.failed_at_unix_milli", Reason: "must be an integer Unix millisecond"}
		}
		return time.UnixMilli(unixMilli), nil
	}
	return time.Time{}, nil
}

func messageString(message redis.XMessage, field string) (string, bool) {
	raw, ok := message.Values[field]
	if !ok {
		return "", false
	}
	value, ok := raw.(string)
	if !ok {
		return fmt.Sprint(raw), true
	}
	return value, true
}

func (o DLQListOptions) Validate() error {
	if o.Shard < 0 {
		return ValidationError{Field: "dlq.shard", Reason: "must be greater than or equal to 0"}
	}
	if o.Start == "" {
		return ValidationError{Field: "dlq.start", Reason: "must not be empty"}
	}
	if o.Stop == "" {
		return ValidationError{Field: "dlq.stop", Reason: "must not be empty"}
	}
	if o.Count <= 0 {
		return ValidationError{Field: "dlq.count", Reason: "must be greater than 0"}
	}
	return nil
}

func (o DLQListOptions) withDefaults() DLQListOptions {
	if o.Start == "" {
		o.Start = "-"
	}
	if o.Stop == "" {
		o.Stop = "+"
	}
	if o.Count == 0 {
		o.Count = DefaultDLQListCount
	}
	return o
}

func (o DLQReplayBatchOptions) Validate() error {
	return DLQListOptions{
		Shard: o.Shard,
		Start: o.Start,
		Stop:  o.Stop,
		Count: o.Count,
	}.Validate()
}

func (o DLQReplayBatchOptions) withDefaults() DLQReplayBatchOptions {
	list := DLQListOptions{
		Shard: o.Shard,
		Start: o.Start,
		Stop:  o.Stop,
		Count: o.Count,
	}.withDefaults()
	o.Shard = list.Shard
	o.Start = list.Start
	o.Stop = list.Stop
	o.Count = list.Count
	return o
}

func (o DLQOptions) Validate() error {
	if err := ValidateName("namespace", o.Namespace); err != nil {
		return err
	}
	if err := o.Queue.Validate(); err != nil {
		return err
	}
	if o.Now == nil {
		return ValidationError{Field: "dlq.now", Reason: "must not be nil"}
	}
	return nil
}

func (o DLQOptions) withDefaults() DLQOptions {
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
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}
