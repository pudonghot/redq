# 测试验证文档

本文档给其他 Agent 或人工 reviewer 使用，用于验证当前延迟队列框架的核心逻辑是否正确。

## 1. 验证范围

需要验证的核心能力：

- Producer 能把任务写入 Redis payload hash 和 delay ZSet。
- Producer 能取消尚未到期的任务，并清理 payload。
- Scheduler 能把到期任务从 ZSet 移动到 Redis Stream。
- Consumer 能通过 Consumer Group 读取 Stream 并执行 Handler。
- Handler 成功后能 ack 消息，并默认清理 payload。
- ack 成功后默认删除原 Redis Stream entry。
- Handler 失败且未超过最大次数时，任务会重新进入 delay ZSet。
- Handler 失败且达到最大次数时，任务会进入 DLQ。
- payload 缺失时能进入 DLQ tombstone，不会长期卡 pending。
- DLQ 能被查询，并能批量 replay 回 delay ZSet。
- Redis Cluster hash tag 与 slot 规则正确。
- 单元测试中的 fake Redis client 能验证 Lua 参数、key 和状态分支。

## 2. 环境要求

本地 Go：

```bash
go version
```

当前项目声明：

```text
go 1.24
```

本地 Redis：

```text
addr: localhost:6379
password: 123456
```

启动 Redis：

```bash
docker compose up -d redis
```

确认 Redis 可访问：

```bash
redis-cli -a 123456 ping
```

期望输出：

```text
PONG
```

## 3. 基础测试命令

运行全部默认测试：

```bash
env GOWORK=off go test ./...
```

期望：

- 所有 package 测试通过。
- 如果未设置 `DELAYQUEUE_REDIS_ADDR`，`tests/integration` 内真实 Redis 测试应自动 skip。
- 不应出现 panic、race、编译失败或 go.sum 缺失。

运行真实 Redis 集成测试：

```bash
env GOWORK=off DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

期望通过的测试：

```text
TestProducerEnqueueRedis
TestProducerCancelRedis
TestProducerCancelDoesNotDeleteStreamTaskRedis
TestSchedulerMovesDueTaskRedis
TestProducerSchedulerConsumerRedis
TestConsumerRetryRedis
TestConsumerDLQAndReplayRedis
TestConsumerMissingPayloadMovesToDLQRedis
```

运行 race 测试：

```bash
env GOWORK=off go test -race . ./internal/rediskey ./internal/shard -count=1
```

期望：

- 通过。
- 不应再出现 `fakeConsumerClient.evals`、`acks`、`claims` 等测试 fake client 的并发读写 race。

运行 Redis key 与分片相关测试：

```bash
env GOWORK=off go test ./internal/rediskey ./internal/shard -count=1 -v
```

期望：

- key builder 生成的 delay/payload/stream/dlq/lease/meta key 使用同一个 hash tag。
- 同一 queue shard 的所有 key 落在同一个 Redis Cluster slot。
- shard 选择对同一 key 稳定。
- shard 结果始终在 `[0, shard_count)` 范围内。

运行微基准：

```bash
env GOWORK=off go test -run '^$' -bench=. ./internal/rediskey ./internal/shard .
```

期望：

- benchmark 能正常执行。
- 不要求固定 ns/op，机器不同结果会不同。

## 4. 真实 Redis 集成测试验证点

### 4.1 Producer 写入

测试：`TestProducerEnqueueRedis`

验证：

- `Enqueue` 后任务 ID 出现在对应 shard 的 delay ZSet。
- ZSet score 等于 `RunAt.UnixMilli()`。
- payload hash 中存在同一个 task ID 的 envelope。

期望：

- `ZScore(delay, taskID)` 成功。
- `HGet(payload, taskID)` 非空。

### 4.2 Producer 取消

测试：

- `TestProducerCancelRedis`
- `TestProducerCancelDoesNotDeleteStreamTaskRedis`

验证：

- 未到期任务取消后从 delay ZSet 删除。
- 未到期任务取消后 payload 被删除。
- 已进入 Stream 的任务 cancel 返回未取消。
- 已进入 Stream 的任务保留 Stream entry 和 payload。

期望：

- 未到期任务 `ZScore(delay, taskID)` 返回 `redis.Nil`。
- 未到期任务 `HGet(payload, taskID)` 返回 `redis.Nil`。
- 已进入 Stream 的任务 `XLen(stream)` 仍等于 `1`。
- 已进入 Stream 的任务 payload 仍存在。

### 4.3 Scheduler 调度

测试：`TestSchedulerMovesDueTaskRedis`

验证：

- 到期任务被 Scheduler 从 delay ZSet 移除。
- 同一任务进入 Redis Stream。

期望：

- `ZScore(delay, taskID)` 返回 `redis.Nil`。
- `XLen(stream)` 等于 `1`。

### 4.4 成功消费

测试：`TestProducerSchedulerConsumerRedis`

验证：

- Consumer Group 能读取 Scheduler 投递的 Stream 消息。
- Handler 能收到正确的 task ID。
- 成功消费后默认清理 payload。
- 成功 ack 后默认删除原 Stream entry。

期望：

- handler 收到 1 条任务。
- handler 收到的 task ID 等于 Producer 返回的 task ID。
- `HGet(payload, taskID)` 返回 `redis.Nil`。
- `XLen(stream)` 等于 `0`。

### 4.5 自动重试

测试：`TestConsumerRetryRedis`

验证：

- Handler 返回 error 时，如果未达到最大尝试次数，任务重新进入 delay ZSet。
- attempt 增加。
- last_error 被记录。
- 原 Stream entry 在 retry ack 成功后被删除。

期望：

- `ZScore(delay, taskID)` 等于下一次运行时间。
- payload envelope 中 `attempt == 1`。
- payload envelope 中 `last_error == "retry failed"`。
- `XLen(stream)` 等于 `0`。

### 4.6 DLQ 与批量重放

测试：`TestConsumerDLQAndReplayRedis`

验证：

- Handler 返回 error 且达到最大尝试次数后，任务进入 DLQ。
- `ListMessages` 能读取 DLQ 消息并还原 task。
- `ReplayBatch` 能把 DLQ 消息移回 delay ZSet。
- replay 后 attempt 和 last_error 被重置。
- 原 Stream entry 在 DLQ ack 成功后被删除。

期望：

- DLQ stream 有 1 条消息。
- `XLen(stream)` 等于 `0`。
- `ListMessages` 返回 1 条消息。
- `ReplayBatch` 返回 1 条 replay 结果，且 `Replayed == true`。
- `ZScore(delay, taskID)` 等于 replay 指定时间。
- payload envelope 中 `attempt == 0`。
- payload envelope 中 `last_error == ""`。
- DLQ stream 长度变为 0。

### 4.7 payload 缺失隔离

测试：`TestConsumerMissingPayloadMovesToDLQRedis`

验证：

- payload hash 中任务内容被删除后，Consumer 不调用业务 Handler。
- Consumer 默认写入一条 DLQ tombstone。
- 原 Stream entry 被 ack 并删除。

期望：

- handler 收到 0 条任务。
- `XLen(stream)` 等于 `0`。
- DLQ stream 有 1 条消息。
- DLQ 消息包含 `missing_payload == "1"`。
- DLQ 消息的 `error` 等于 `redq.ErrMissingPayload.Error()`。

## 5. 单元测试验证点

单元测试不依赖真实 Redis，而是用 fake client 验证内部调用是否正确。

重点检查：

- `producer_test.go`
  - enqueue 使用正确 Lua。
  - cancel 使用正确 Lua。
  - key 使用同一 namespace/queue/shard。
  - payload envelope 字段正确。
  - duplicate 结果稳定。
  - 未到期任务 cancel 返回 `Canceled=true`。
  - 不存在或已进入 Stream 的任务 cancel 返回 `Canceled=false`。
  - payload 超限不会访问 Redis。
  - queue 不匹配会在本地拒绝，不访问 Redis。
  - shard 选择只依赖 task ID，不受 `IdempotencyKey` 影响。

- `scheduler_test.go`
  - Scheduler 先 claim lease，再 move due tasks。
  - 未抢到 lease 的 shard 不调度。
  - release 只释放当前 owner 的 lease。
  - Redis Eval 错误会向上返回。

- `consumer_test.go`
  - 成功消费默认走 ack + payload cleanup + Stream cleanup Lua。
  - 可配置不清理 payload，但仍通过 Lua 校验 pending owner 并 ack。
  - 可配置保留 Stream entry。
  - 并发配置能让 batch 内多个 handler 同时运行。
  - 失败未耗尽时走 retry Lua。
  - 失败耗尽时走 DLQ Lua。
  - retry/DLQ Lua 返回 0 时视为 stale，不计入成功处理。
  - payload 缺失默认写入 DLQ tombstone。
  - payload 缺失也可配置保留 pending 并返回 `ErrMissingPayload`。
  - 已存在 Consumer Group 的 `BUSYGROUP` 错误可忽略。
  - pending recovery 使用 `XAUTOCLAIM` 并复用消费处理逻辑。

- `dlq_test.go`
  - 单条 replay 会重置 attempt/last_error。
  - DLQ 消息不存在时返回 `ErrDLQMessageNotFound`。
  - DLQ list 能合并 Stream 字段与 payload envelope。
  - 缺失 payload tombstone 可查询但不能 replay。
  - 批量 replay 会逐条调用 replay 逻辑。

- `internal/rediskey`
  - key 格式正确。
  - hash tag 正确。
  - cluster slot 计算符合 CRC16 规则。

- `internal/shard`
  - shard 选择稳定。
  - shard 范围正确。
  - 空 key 和非法 shard_count 被拒绝。

## 6. 人工检查清单

建议其他 Agent 按以下清单审查：

- 所有 Lua 脚本传入的 `KEYS` 是否都属于同一 queue shard。
- cancel 是否只在 `ZREM delay` 成功时删除 payload，避免误删已进入 Stream 的任务 payload。
- ack/retry/DLQ 脚本是否先校验 pending owner，并在 stale 时返回 0。
- 多实例 Consumer 是否使用唯一 `ConsumerName`；如果手工复用名称，owner 校验无法区分实例。
- retry/DLQ 脚本 stale 返回 0 时是否不会写替代状态。
- 成功、retry、DLQ、payload 缺失路径是否都覆盖 Stream retention。
- replay 脚本是否先删除 DLQ 消息，再写回 delay ZSet，避免重复 replay。
- 成功消费是否默认清理 payload，避免 Redis 内存泄漏。
- `PayloadCleanupNever` 是否仍保持成功 ack 行为，且不会删除 payload。
- `StreamRetentionKeep` 是否保留原 Stream entry。
- payload 缺失 tombstone 是否可查询且不能 replay。
- Handler 错误路径是否不会直接丢弃任务。
- Consumer pending recovery 的 `PendingMinIdle` 是否可能导致重复消费，文档是否提醒业务幂等。
- 真实 Redis 集成测试是否清理测试 key，避免污染本地 Redis。

## 7. 已知边界

- 当前真实集成测试使用 standalone Redis，不是多节点 Redis Cluster。
- Redis Cluster 多节点环境下的端到端链路仍需单独验证。
- stale ownership 当前主要由 fake client 单元测试覆盖，仍需真实 Redis 集成测试验证 `XAUTOCLAIM` 后旧 owner 的 ack/retry/DLQ 副作用。
- 端到端吞吐、延迟和 Redis 内存占用仍需压测报告支撑。
- Prometheus metrics、structured logger hook 和 OpenTelemetry tracing hook 仍待实现。
- At-Least-Once 语义下重复消费是预期行为，业务必须幂等。
