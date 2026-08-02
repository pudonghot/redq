package redq

import "github.com/redis/go-redis/v9"

// RedisClient 是 go-redis UniversalClient 的别名。
type RedisClient = redis.UniversalClient

// NewRedisClient 根据 RedisConfig 创建 go-redis UniversalClient。
func NewRedisClient(config RedisConfig) (RedisClient, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return redis.NewUniversalClient(config.UniversalOptions()), nil
}
