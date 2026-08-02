package redq

import "testing"

// 验证默认配置可以直接通过校验；期望开箱默认值是一个合法的最小配置。
func TestDefaultConfigValidate(t *testing.T) {
	config := DefaultConfig()
	if err := config.Validate(); err != nil {
		t.Fatalf("default config should be valid: %v", err)
	}
}

// 验证 RedisConfig 能正确转换为 go-redis UniversalOptions；期望地址、账号、密码和 DB 原样传递。
func TestRedisConfigUniversalOptions(t *testing.T) {
	config := RedisConfig{
		Addrs:    []string{"localhost:6379"},
		Username: "user",
		Password: "pass",
		DB:       2,
	}

	options := config.UniversalOptions()
	if got, want := options.Addrs[0], "localhost:6379"; got != want {
		t.Fatalf("addr = %q, want %q", got, want)
	}
	if got, want := options.Username, "user"; got != want {
		t.Fatalf("username = %q, want %q", got, want)
	}
	if got, want := options.Password, "pass"; got != want {
		t.Fatalf("password = %q, want %q", got, want)
	}
	if got, want := options.DB, 2; got != want {
		t.Fatalf("db = %d, want %d", got, want)
	}
}

// 验证队列名校验会拒绝 Redis hash tag 特殊字符；期望非法 queue name 返回错误。
func TestQueueConfigValidateRejectsInvalidQueueName(t *testing.T) {
	config := DefaultQueueConfig("bad{name}")
	if err := config.Validate(); err == nil {
		t.Fatal("expected invalid queue name")
	}
}

// 验证全局配置不允许重复 queue；期望重复队列名返回配置错误。
func TestConfigValidateRejectsDuplicateQueue(t *testing.T) {
	config := DefaultConfig()
	config.Queues = append(config.Queues, DefaultQueueConfig(DefaultQueueName))

	if err := config.Validate(); err == nil {
		t.Fatal("expected duplicate queue error")
	}
}

// 验证 Consumer 会拒绝未知 Stream retention 策略；期望配置错误能在启动前暴露。
func TestConsumerOptionsValidateRejectsInvalidStreamRetention(t *testing.T) {
	options := DefaultConsumerOptions("email")
	options.ConsumerName = "consumer-1"
	options.StreamRetention = StreamRetentionPolicy(99)

	if err := options.Validate(); err == nil {
		t.Fatal("expected invalid stream retention error")
	}
}

// 验证 Consumer 会拒绝未知 missing payload 策略；期望配置错误能在启动前暴露。
func TestConsumerOptionsValidateRejectsInvalidMissingPayload(t *testing.T) {
	options := DefaultConsumerOptions("email")
	options.ConsumerName = "consumer-1"
	options.MissingPayload = MissingPayloadPolicy(99)

	if err := options.Validate(); err == nil {
		t.Fatal("expected invalid missing payload error")
	}
}
