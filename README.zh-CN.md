# redq

[English](README.md)

redq 是一个面向生产环境的 Go 延迟队列库，底层基于 Redis 实现。

项目名有两层含义：一层是 **Redis delay queue**，另一层是 **re-dq**，表示用 Redis 原生能力重新组织一套清晰、可嵌入、可验证的延迟队列实现。

```text
Producer -> Redis ZSet -> Scheduler -> Redis Stream -> Consumer Group -> Handler
```

## 适用场景

- 延迟发送邮件、短信、Webhook、站内信。
- 订单超时关闭、支付超时检查、权益过期处理。
- 异步任务失败后的自动重试。
- 需要 DLQ 查询和 replay 的后台任务。
- 希望使用 Redis，而不是额外引入独立 MQ 的 Go 服务。

## 核心能力

- 使用 Redis ZSet 存储延迟任务。
- 使用 Scheduler 将到期任务批量移动到 Redis Stream。
- 使用 Redis Stream Consumer Group 消费任务。
- 支持多 queue、多 shard。
- Redis Cluster-safe key 设计。
- Scheduler shard lease 抢占与续租。
- Consumer 并发控制。
- At-Least-Once 投递语义。
- Handler 失败后自动 retry。
- 超过最大尝试次数后进入 DLQ。
- DLQ 查询、单条 replay、批量 replay。
- 通过 `XAUTOCLAIM` 恢复 pending 消息。
- payload 与 ZSet/Stream entry 分离存储。
- 成功消费后默认清理 payload。
- ack 成功后默认删除原 Stream entry。
- payload 缺失时默认写入 DLQ tombstone，避免消息长期卡 pending。
- ack、retry、DLQ 的 Lua 脚本都会校验 pending owner，避免 stale consumer 回写状态。

## 安装

```bash
go get github.com/pudonghot/redq
```

项目要求 Go 1.24+，Redis 需要支持 ZSet、Stream、Consumer Group、Lua 和 `XAUTOCLAIM`。

## 快速开始

启动本地 Redis：

```bash
docker compose up -d redis
```

本地 Docker Compose Redis 密码为：

```text
123456
```

基础接入：

```go
redisClient, err := redq.NewRedisClient(redq.RedisConfig{
	Addrs:    []string{"localhost:6379"},
	Password: "123456",
})
if err != nil {
	return err
}
defer redisClient.Close()

queue := redq.QueueConfig{
	Name:            "email",
	Shards:          16,
	MaxPayloadBytes: 256 * 1024,
	DefaultAttempts: 3,
}
```

写入延迟任务：

```go
producer, err := redq.NewProducer(redisClient, redq.ProducerOptions{
	Namespace: "redq",
	Queue:     queue,
})
if err != nil {
	return err
}

result, err := producer.Enqueue(ctx, redq.Task{
	Payload:        []byte(`{"user_id":123,"template":"welcome"}`),
	RunAt:          time.Now().Add(5 * time.Minute),
	MaxAttempts:    3,
	IdempotencyKey: "email:welcome:123",
})
if err != nil {
	return err
}
```

取消尚未到期的任务：

```go
cancelResult, err := producer.Cancel(ctx, result.TaskID)
```

`Cancel` 只会删除仍在 delay ZSet 中的任务。已经进入 Stream 的任务不会被删除，需要业务侧幂等兜底。

启动 Scheduler：

```go
scheduler, err := redq.NewScheduler(redisClient, redq.SchedulerOptions{
	Namespace:  "redq",
	Queue:      queue,
	InstanceID: "scheduler-1",
	BatchSize:  100,
	LeaseTTL:   10 * time.Second,
})
if err != nil {
	return err
}

go func() {
	_ = scheduler.Start(ctx)
}()
```

启动 Consumer：

```go
type EmailHandler struct{}

func (EmailHandler) Handle(ctx context.Context, task *redq.Task) error {
	// 业务侧必须根据 task.ID、task.IdempotencyKey 或 payload 里的业务主键做幂等。
	return nil
}

consumer, err := redq.NewConsumer(redisClient, EmailHandler{}, redq.ConsumerOptions{
	Namespace:       "redq",
	Queue:           queue,
	Group:           "email-workers",
	ConsumerName:    "consumer-1",
	ReadCount:       10,
	Concurrency:     8,
	PendingMinIdle:  30 * time.Second,
	RetryPolicy:     redq.FixedRetryPolicy{Interval: time.Minute},
	PayloadCleanup:  redq.PayloadCleanupOnSuccess,
	StreamRetention: redq.StreamRetentionDeleteOnAck,
	MissingPayload:  redq.MissingPayloadMoveToDLQ,
})
if err != nil {
	return err
}

go func() {
	_ = consumer.Start(ctx)
}()
```

查询和重放 DLQ：

```go
dlq, err := redq.NewDLQ(redisClient, redq.DLQOptions{
	Namespace: "redq",
	Queue:     queue,
})
if err != nil {
	return err
}

messages, err := dlq.ListMessages(ctx, redq.DLQListOptions{
	Shard: 0,
	Count: 100,
})

results, err := dlq.ReplayBatch(ctx, redq.DLQReplayBatchOptions{
	Shard: 0,
	Count: 100,
	RunAt: time.Now().Add(time.Minute),
})
```

## 投递语义

redq 提供 **At-Least-Once** 投递，不承诺 Exactly-Once。

业务 Handler 必须可重入、可幂等。推荐使用以下字段作为幂等依据：

- `Task.ID`
- `Task.IdempotencyKey`
- 业务 payload 中的业务主键

可能重复消费的场景包括：

- Consumer 执行业务成功，但在 `XACK` 前崩溃。
- pending 消息被其他 consumer reclaim。
- 网络异常导致 Redis 命令结果不明确。
- Handler 执行时间超过 pending reclaim 的 idle 阈值。

## Redis Key 设计

同一个 queue shard 的所有 key 使用同一个 Redis Cluster hash tag，避免 Lua 和多 key 操作跨 slot：

```text
redq:{<queue>:<shard>}:delay
redq:{<queue>:<shard>}:payload
redq:{<queue>:<shard>}:stream
redq:{<queue>:<shard>}:dlq
redq:{<queue>:<shard>}:lease
redq:{<queue>:<shard>}:meta
```

示例：

```text
redq:{email:3}:delay
redq:{email:3}:payload
redq:{email:3}:stream
redq:{email:3}:dlq
redq:{email:3}:lease
```

## 开发与验证

运行全部测试：

```bash
go test ./...
```

运行 race 测试：

```bash
go test -race . ./internal/rediskey ./internal/shard -count=1
```

运行真实 Redis 集成测试：

```bash
DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

运行 benchmark：

```bash
go test -run '^$' -bench=. ./internal/rediskey ./internal/shard .
```

## 文档

- [架构说明](docs/architecture.md)
- [Redis Cluster 说明](docs/redis-cluster.md)
- [测试验证文档](docs/testing-verification.md)

## License

MIT。详见 [LICENSE](LICENSE)。
