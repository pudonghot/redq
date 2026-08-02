package redq

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pudonghot/redq/internal/lua"
	"github.com/pudonghot/redq/internal/rediskey"
	"github.com/pudonghot/redq/internal/shard"
)

type Producer interface {
	Enqueue(ctx context.Context, task Task) (*EnqueueResult, error)
}

type Canceler interface {
	Cancel(ctx context.Context, taskID string) (*CancelResult, error)
}

type CancelableProducer interface {
	Producer
	Canceler
}

// ProducerClient 是 Producer 需要的最小 Redis 能力，便于单元测试用 fake client 替换。
type ProducerClient interface {
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd
}

// ProducerOptions 配置 Producer 的 namespace、queue、ID 生成器和时间来源。
type ProducerOptions struct {
	Namespace   string
	Queue       QueueConfig
	IDGenerator IDGenerator
	Now         func() time.Time
}

// DefaultProducerOptions 返回生产者默认配置。
func DefaultProducerOptions(queue string) ProducerOptions {
	return ProducerOptions{
		Namespace:   DefaultNamespace,
		Queue:       DefaultQueueConfig(queue),
		IDGenerator: NewUUID,
		Now:         time.Now,
	}
}

// RedisProducer 是基于 Redis ZSet + payload hash 的 Producer 实现。
type RedisProducer struct {
	client          ProducerClient
	queue           QueueConfig
	keyBuilder      rediskey.Builder
	generateID      IDGenerator
	now             func() time.Time
	maxPayload      int
	shardCount      int
	defaultAttempts int
}

// NewProducer 创建 RedisProducer。
func NewProducer(client ProducerClient, options ProducerOptions) (*RedisProducer, error) {
	if client == nil {
		return nil, ValidationError{Field: "producer.client", Reason: "must not be nil"}
	}

	options = options.withDefaults()
	if err := options.Validate(); err != nil {
		return nil, err
	}

	return &RedisProducer{
		client:          client,
		queue:           options.Queue,
		keyBuilder:      rediskey.NewBuilder(options.Namespace),
		generateID:      options.IDGenerator,
		now:             options.Now,
		maxPayload:      options.Queue.MaxPayloadBytes,
		shardCount:      options.Queue.Shards,
		defaultAttempts: options.Queue.DefaultAttempts,
	}, nil
}

// Enqueue 校验任务、选择 shard，并通过 Lua 原子写入 payload hash 和 delay ZSet。
func (p *RedisProducer) Enqueue(ctx context.Context, task Task) (*EnqueueResult, error) {
	task, err := p.prepareTask(task)
	if err != nil {
		return nil, err
	}

	shardID, err := shard.Select(task.ID, p.shardCount)
	if err != nil {
		return nil, err
	}

	keys, err := p.keyBuilder.ForShard(task.Queue, shardID)
	if err != nil {
		return nil, err
	}

	encoded, err := encodeTaskEnvelope(task, shardID, p.now())
	if err != nil {
		return nil, err
	}

	value, err := p.client.Eval(
		ctx,
		lua.EnqueueTask,
		[]string{keys.Payload, keys.Delay},
		task.ID,
		task.RunAt.UnixMilli(),
		string(encoded),
	).Int64()
	if err != nil {
		return nil, fmt.Errorf("redq: enqueue task: %w", err)
	}

	return &EnqueueResult{
		TaskID:    task.ID,
		Queue:     task.Queue,
		Shard:     shardID,
		Duplicate: value == 0,
	}, nil
}

// Cancel 删除尚未到期的延迟任务。已经进入 Stream 或不存在的任务会返回 Canceled=false。
func (p *RedisProducer) Cancel(ctx context.Context, taskID string) (*CancelResult, error) {
	if taskID == "" {
		return nil, ValidationError{Field: "task.id", Reason: "must not be empty"}
	}

	shardID, err := shard.Select(taskID, p.shardCount)
	if err != nil {
		return nil, err
	}

	keys, err := p.keyBuilder.ForShard(p.queue.Name, shardID)
	if err != nil {
		return nil, err
	}

	value, err := p.client.Eval(
		ctx,
		lua.CancelTask,
		[]string{keys.Payload, keys.Delay},
		taskID,
	).Int64()
	if err != nil {
		return nil, fmt.Errorf("redq: cancel task: %w", err)
	}

	return &CancelResult{
		TaskID:   taskID,
		Queue:    p.queue.Name,
		Shard:    shardID,
		Canceled: value == 1,
	}, nil
}

func (p *RedisProducer) prepareTask(task Task) (Task, error) {
	if task.Queue == "" {
		task.Queue = p.queue.Name
	} else if task.Queue != p.queue.Name {
		return Task{}, ValidationError{
			Field:  "task.queue",
			Reason: fmt.Sprintf("must match producer queue %q", p.queue.Name),
		}
	}
	if task.MaxAttempts == 0 {
		task.MaxAttempts = p.defaultAttempts
	}
	if task.RunAt.IsZero() {
		task.RunAt = p.now()
	}
	if task.ID == "" {
		id, err := p.generateID()
		if err != nil {
			return Task{}, fmt.Errorf("redq: generate task id: %w", err)
		}
		task.ID = id
	}
	if task.ID == "" {
		return Task{}, ValidationError{Field: "task.id", Reason: "must not be empty"}
	}
	if len(task.Payload) > p.maxPayload {
		return Task{}, ValidationError{Field: "payload", Reason: fmt.Sprintf("exceeds max size %d", p.maxPayload)}
	}
	if err := task.Validate(); err != nil {
		return Task{}, err
	}
	return task, nil
}

func (o ProducerOptions) Validate() error {
	if err := ValidateName("namespace", o.Namespace); err != nil {
		return err
	}
	if err := o.Queue.Validate(); err != nil {
		return err
	}
	if o.IDGenerator == nil {
		return ValidationError{Field: "producer.id_generator", Reason: "must not be nil"}
	}
	if o.Now == nil {
		return ValidationError{Field: "producer.now", Reason: "must not be nil"}
	}
	return nil
}

func (o ProducerOptions) withDefaults() ProducerOptions {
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
	if o.IDGenerator == nil {
		o.IDGenerator = NewUUID
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}
