package redq

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pudonghot/redq/internal/lua"
	"github.com/pudonghot/redq/internal/rediskey"
)

const (
	DefaultSchedulerBatchSize       = 100
	DefaultSchedulerTickInterval    = 200 * time.Millisecond
	DefaultSchedulerLeaseTTL        = 10 * time.Second
	DefaultSchedulerShutdownTimeout = 5 * time.Second
)

type Scheduler interface {
	Start(ctx context.Context) error
}

// SchedulerClient 是 Scheduler 需要的最小 Redis 能力，便于单元测试替换。
type SchedulerClient interface {
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd
}

// SchedulerOptions 配置 Scheduler 的 shard lease、批量大小和调度周期。
type SchedulerOptions struct {
	Namespace       string
	Queue           QueueConfig
	InstanceID      string
	BatchSize       int
	TickInterval    time.Duration
	LeaseTTL        time.Duration
	ShutdownTimeout time.Duration
	Now             func() time.Time
}

// DefaultSchedulerOptions 返回 Scheduler 默认配置。
func DefaultSchedulerOptions(queue string) SchedulerOptions {
	return SchedulerOptions{
		Namespace:       DefaultNamespace,
		Queue:           DefaultQueueConfig(queue),
		BatchSize:       DefaultSchedulerBatchSize,
		TickInterval:    DefaultSchedulerTickInterval,
		LeaseTTL:        DefaultSchedulerLeaseTTL,
		ShutdownTimeout: DefaultSchedulerShutdownTimeout,
		Now:             time.Now,
	}
}

// RedisScheduler 负责抢占 shard lease，并把到期任务从 delay ZSet 移动到 Stream。
type RedisScheduler struct {
	client          SchedulerClient
	queue           QueueConfig
	instanceID      string
	batchSize       int
	tickInterval    time.Duration
	leaseTTL        time.Duration
	shutdownTimeout time.Duration
	now             func() time.Time
	keyBuilder      rediskey.Builder
	ownedShards     map[int]struct{}
}

// NewScheduler 创建 RedisScheduler。
func NewScheduler(client SchedulerClient, options SchedulerOptions) (*RedisScheduler, error) {
	if client == nil {
		return nil, ValidationError{Field: "scheduler.client", Reason: "must not be nil"}
	}

	options = options.withDefaults()
	if options.InstanceID == "" {
		id, err := NewUUID()
		if err != nil {
			return nil, fmt.Errorf("redq: generate scheduler instance id: %w", err)
		}
		options.InstanceID = id
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}

	return &RedisScheduler{
		client:          client,
		queue:           options.Queue,
		instanceID:      options.InstanceID,
		batchSize:       options.BatchSize,
		tickInterval:    options.TickInterval,
		leaseTTL:        options.LeaseTTL,
		shutdownTimeout: options.ShutdownTimeout,
		now:             options.Now,
		keyBuilder:      rediskey.NewBuilder(options.Namespace),
		ownedShards:     make(map[int]struct{}),
	}, nil
}

// Start 持续运行调度循环，直到 ctx 结束。
func (s *RedisScheduler) Start(ctx context.Context) error {
	if _, err := s.RunOnce(ctx); err != nil {
		return err
	}

	ticker := time.NewTicker(s.tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.releaseOwnedShards()
			return nil
		case <-ticker.C:
			if _, err := s.RunOnce(ctx); err != nil {
				return err
			}
		}
	}
}

// RunOnce 执行一轮所有 shard 的 lease claim 和到期任务调度，主要用于测试和受控调度。
func (s *RedisScheduler) RunOnce(ctx context.Context) (int, error) {
	total := 0
	for shard := 0; shard < s.queue.Shards; shard++ {
		claimed, err := s.claimShard(ctx, shard)
		if err != nil {
			return total, err
		}
		if !claimed {
			delete(s.ownedShards, shard)
			continue
		}

		s.ownedShards[shard] = struct{}{}
		moved, err := s.moveDueTasks(ctx, shard)
		if err != nil {
			return total, err
		}
		total += moved
	}
	return total, nil
}

func (s *RedisScheduler) claimShard(ctx context.Context, shard int) (bool, error) {
	keys, err := s.keyBuilder.ForShard(s.queue.Name, shard)
	if err != nil {
		return false, err
	}

	value, err := s.client.Eval(
		ctx,
		lua.ClaimLease,
		[]string{keys.Lease},
		s.instanceID,
		s.leaseTTL.Milliseconds(),
	).Int64()
	if err != nil {
		return false, fmt.Errorf("redq: claim scheduler lease: %w", err)
	}
	return value == 1, nil
}

func (s *RedisScheduler) moveDueTasks(ctx context.Context, shard int) (int, error) {
	keys, err := s.keyBuilder.ForShard(s.queue.Name, shard)
	if err != nil {
		return 0, err
	}

	now := s.now().UnixMilli()
	value, err := s.client.Eval(
		ctx,
		lua.MoveDueTasks,
		[]string{keys.Delay, keys.Stream},
		now,
		s.batchSize,
		s.queue.Name,
		strconv.Itoa(shard),
	).Int64()
	if err != nil {
		return 0, fmt.Errorf("redq: move due tasks: %w", err)
	}
	return int(value), nil
}

func (s *RedisScheduler) releaseShard(ctx context.Context, shard int) error {
	keys, err := s.keyBuilder.ForShard(s.queue.Name, shard)
	if err != nil {
		return err
	}

	if _, err := s.client.Eval(
		ctx,
		lua.ReleaseLease,
		[]string{keys.Lease},
		s.instanceID,
	).Int64(); err != nil {
		return fmt.Errorf("redq: release scheduler lease: %w", err)
	}
	delete(s.ownedShards, shard)
	return nil
}

func (s *RedisScheduler) releaseOwnedShards() {
	if len(s.ownedShards) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
	defer cancel()

	for shard := range s.ownedShards {
		_ = s.releaseShard(ctx, shard)
	}
}

func (o SchedulerOptions) Validate() error {
	if err := ValidateName("namespace", o.Namespace); err != nil {
		return err
	}
	if err := o.Queue.Validate(); err != nil {
		return err
	}
	if o.InstanceID == "" {
		return ValidationError{Field: "scheduler.instance_id", Reason: "must not be empty"}
	}
	if o.BatchSize <= 0 {
		return ValidationError{Field: "scheduler.batch_size", Reason: "must be greater than 0"}
	}
	if o.TickInterval <= 0 {
		return ValidationError{Field: "scheduler.tick_interval", Reason: "must be greater than 0"}
	}
	if o.LeaseTTL <= 0 {
		return ValidationError{Field: "scheduler.lease_ttl", Reason: "must be greater than 0"}
	}
	if o.LeaseTTL <= o.TickInterval {
		return ValidationError{Field: "scheduler.lease_ttl", Reason: "must be greater than tick interval"}
	}
	if o.ShutdownTimeout <= 0 {
		return ValidationError{Field: "scheduler.shutdown_timeout", Reason: "must be greater than 0"}
	}
	if o.Now == nil {
		return ValidationError{Field: "scheduler.now", Reason: "must not be nil"}
	}
	return nil
}

func (o SchedulerOptions) withDefaults() SchedulerOptions {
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
	if o.BatchSize == 0 {
		o.BatchSize = DefaultSchedulerBatchSize
	}
	if o.TickInterval == 0 {
		o.TickInterval = DefaultSchedulerTickInterval
	}
	if o.LeaseTTL == 0 {
		o.LeaseTTL = DefaultSchedulerLeaseTTL
	}
	if o.ShutdownTimeout == 0 {
		o.ShutdownTimeout = DefaultSchedulerShutdownTimeout
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}
