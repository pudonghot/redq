package redq

import (
	"regexp"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	DefaultNamespace       = "redq"
	DefaultQueueName       = "default"
	DefaultShardCount      = 16
	DefaultMaxPayloadBytes = 256 * 1024
)

var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type Config struct {
	Namespace string
	Redis     RedisConfig
	Queues    []QueueConfig
}

// DefaultConfig 返回框架默认配置。
func DefaultConfig() Config {
	return Config{
		Namespace: DefaultNamespace,
		Redis:     DefaultRedisConfig(),
		Queues: []QueueConfig{
			DefaultQueueConfig(DefaultQueueName),
		},
	}
}

// Validate 校验全局配置。
func (c Config) Validate() error {
	namespace := c.Namespace
	if namespace == "" {
		namespace = DefaultNamespace
	}
	if err := ValidateName("namespace", namespace); err != nil {
		return err
	}
	if err := c.Redis.Validate(); err != nil {
		return err
	}
	if len(c.Queues) == 0 {
		return ValidationError{Field: "queues", Reason: "must contain at least one queue"}
	}
	seen := make(map[string]struct{}, len(c.Queues))
	for _, queue := range c.Queues {
		if err := queue.Validate(); err != nil {
			return err
		}
		if _, ok := seen[queue.Name]; ok {
			return ValidationError{Field: "queues", Reason: "duplicate queue " + queue.Name}
		}
		seen[queue.Name] = struct{}{}
	}
	return nil
}

// QueueConfig 描述一个队列的分片数、payload 大小上限和默认尝试次数。
type QueueConfig struct {
	Name            string
	Shards          int
	MaxPayloadBytes int
	DefaultAttempts int
}

// DefaultQueueConfig 返回指定队列名的默认配置。
func DefaultQueueConfig(name string) QueueConfig {
	return QueueConfig{
		Name:            name,
		Shards:          DefaultShardCount,
		MaxPayloadBytes: DefaultMaxPayloadBytes,
		DefaultAttempts: DefaultMaxAttempts,
	}
}

// Validate 校验队列配置。
func (c QueueConfig) Validate() error {
	if err := ValidateQueueName(c.Name); err != nil {
		return err
	}
	if c.Shards <= 0 {
		return ValidationError{Field: "queue.shards", Reason: "must be greater than 0"}
	}
	if c.MaxPayloadBytes <= 0 {
		return ValidationError{Field: "queue.max_payload_bytes", Reason: "must be greater than 0"}
	}
	if c.DefaultAttempts <= 0 {
		return ValidationError{Field: "queue.default_attempts", Reason: "must be greater than 0"}
	}
	return nil
}

// RedisConfig 描述 Redis 连接配置。
type RedisConfig struct {
	Addrs        []string
	Username     string
	Password     string
	DB           int
	Protocol     int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolSize     int
	MinIdleConns int
}

// DefaultRedisConfig 返回本地 Redis 默认配置。
func DefaultRedisConfig() RedisConfig {
	return RedisConfig{
		Addrs: []string{"localhost:6379"},
	}
}

// Validate 校验 Redis 配置。
func (c RedisConfig) Validate() error {
	if len(c.Addrs) == 0 {
		return ValidationError{Field: "redis.addrs", Reason: "must contain at least one address"}
	}
	for _, addr := range c.Addrs {
		if addr == "" {
			return ValidationError{Field: "redis.addrs", Reason: "must not contain an empty address"}
		}
	}
	if c.DB < 0 {
		return ValidationError{Field: "redis.db", Reason: "must be greater than or equal to 0"}
	}
	if c.Protocol < 0 {
		return ValidationError{Field: "redis.protocol", Reason: "must be greater than or equal to 0"}
	}
	if c.PoolSize < 0 {
		return ValidationError{Field: "redis.pool_size", Reason: "must be greater than or equal to 0"}
	}
	if c.MinIdleConns < 0 {
		return ValidationError{Field: "redis.min_idle_conns", Reason: "must be greater than or equal to 0"}
	}
	return nil
}

// UniversalOptions 转换为 go-redis UniversalOptions。
func (c RedisConfig) UniversalOptions() *redis.UniversalOptions {
	return &redis.UniversalOptions{
		Addrs:        append([]string(nil), c.Addrs...),
		Username:     c.Username,
		Password:     c.Password,
		DB:           c.DB,
		Protocol:     c.Protocol,
		DialTimeout:  c.DialTimeout,
		ReadTimeout:  c.ReadTimeout,
		WriteTimeout: c.WriteTimeout,
		PoolSize:     c.PoolSize,
		MinIdleConns: c.MinIdleConns,
	}
}

func ValidateQueueName(name string) error {
	return ValidateName("queue", name)
}

func ValidateName(field string, name string) error {
	if !namePattern.MatchString(name) {
		return ValidationError{
			Field:  field,
			Reason: "must match " + namePattern.String(),
		}
	}
	return nil
}
