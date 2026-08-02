# 当前设计与代码逻辑验证结果

验证日期：2026-07-30

> 后续修复记录见 [生产化问题修复记录 2026-07-30](production-readiness-fixes-2026-07-30.md)，修复后二次验证见 [生产化修复后二次验证结果](post-fix-validation-2026-07-30.md)。本文保留为当时验证输入和问题清单。

## 1. 结论

当前实现的主设计方向成立：Producer 使用 Redis ZSet + payload hash 入队，Scheduler 通过 shard lease 将到期任务搬入 Redis Stream，Consumer Group 执行业务 Handler，并在失败时进入 retry 或 DLQ。默认单元测试、核心组件测试和真实 Redis 集成测试都能通过。

但当前代码还不建议直接标记为“生产级完成”。主要原因是几个边界风险尚未处理：retry/DLQ Lua 对 `XACK=0` 的竞争场景不设防、Stream 没有删除或裁剪策略、同一 task ID 在 idempotency key 变化时可能跨 shard 重复、Consumer 并发测试在 race 模式下自身存在数据竞争。

## 2. 已验证通过的设计点

### 2.1 Producer 入队

代码位置：

- `producer.go`
- `internal/lua/enqueue.go`

验证结果：

- 本地校验会补齐 queue、max attempts、run_at、task ID。
- payload 超限会在访问 Redis 前失败。
- Lua 使用同 shard 的 payload hash 和 delay ZSet。
- 入队脚本先检查 `HEXISTS payload task_id`，再 `HSET` 和 `ZADD`，单 shard 内原子性成立。
- duplicate 的判断依赖当前 shard 的 payload hash。

### 2.2 Scheduler 调度

代码位置：

- `scheduler.go`
- `internal/lua/scheduler.go`

验证结果：

- Scheduler 会逐 shard claim lease。
- 抢到 lease 后才执行到期任务迁移。
- `MoveDueTasks` 先 `ZRANGEBYSCORE`，逐条 `ZREM`，只有 `ZREM=1` 时才 `XADD` 到 Stream。
- 同 shard key 使用同一个 Redis Cluster hash tag，Lua 单 slot 约束成立。

### 2.3 Consumer 成功消费

代码位置：

- `consumer.go`
- `internal/lua/consumer.go`

验证结果：

- Consumer 会创建 Consumer Group，并忽略 `BUSYGROUP`。
- 普通消费使用 `XREADGROUP ... ">"` 读取新消息。
- pending recovery 使用 `XAUTOCLAIM`。
- 成功路径默认通过 Lua 先 `XACK`，仅当 ack 成功才 `HDEL payload`。
- `PayloadCleanupNever` 会直接 `XACK`，保留 payload。

### 2.4 Retry / DLQ / Replay

代码位置：

- `consumer.go`
- `dlq.go`
- `internal/lua/consumer.go`

验证结果：

- Handler 失败后 attempt 会加 1。
- 未达到 `MaxAttempts` 时写回 delay ZSet，并记录 `last_error`。
- 达到 `MaxAttempts` 时写入 DLQ Stream，并记录错误和失败时间。
- DLQ replay 会重置 `Attempt=0`、清空 `LastError`，再放回 delay ZSet。
- replay Lua 通过 `XDEL dlq_message_id` 作为竞争门，只有删除成功才写回 delay ZSet。

## 3. 测试执行结果

### 3.1 全量测试

命令：

```bash
env GOWORK=off go test ./... -count=1
```

结果：通过。

覆盖范围：

- `internal/rediskey`
- `internal/shard`
- root package `redq`
- `tests/integration`

### 3.2 真实 Redis 集成测试

命令：

```bash
env GOWORK=off DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

首次在沙箱内运行失败，错误为本地端口访问被沙箱拦截：

```text
connect: operation not permitted
```

授权本地 Redis 访问后重跑通过，包含以下测试：

- `TestProducerEnqueueRedis`
- `TestSchedulerMovesDueTaskRedis`
- `TestProducerSchedulerConsumerRedis`
- `TestConsumerRetryRedis`
- `TestConsumerDLQAndReplayRedis`

### 3.3 Race 测试

命令：

```bash
env GOWORK=off go test -race . ./internal/rediskey ./internal/shard -count=1
```

结果：失败。

失败点是 `consumer_test.go` 中 `fakeConsumerClient.evals` 在并发消费测试里被多个 goroutine 同时 append。这个 race 属于测试 fake client 的线程安全问题，不直接证明生产 Redis client 有 race；但它会阻碍用 `-race` 继续验证 Consumer 并发逻辑。

## 4. 发现的问题与风险

### P1：retry / DLQ Lua 在 `XACK=0` 时仍可能写入替代状态

代码位置：

- `internal/lua/consumer.go`
- `consumer.go`

当前脚本顺序：

- `RetryTask`：先 `HSET payload`、`ZADD delay`，再 `XACK`。
- `MoveToDLQ`：先 `HSET payload`、`XADD dlq`，再 `XACK`。

风险场景：

1. Consumer A 正在处理消息。
2. 因 `PendingMinIdle` 配置过小，Consumer B 通过 `XAUTOCLAIM` 认领同一条 pending 消息。
3. A 处理成功并 ack，同时清理 payload。
4. B 基于旧 payload 执行失败路径。
5. retry/DLQ Lua 即使最终 `XACK=0`，也已经写回 payload + delay 或 DLQ。

影响：

- 已成功消费的任务可能被重新放回 delay ZSet。
- 已成功消费的任务可能被写入 DLQ。
- 这超出了普通 At-Least-Once 的“重复执行”风险，属于状态回退/复活风险。

建议：

- 在 Lua 内先执行 `XACK`，只有 `acked == 1` 时才写 retry/DLQ 替代状态。因为 Lua 脚本整体原子执行，先 ack 后写状态不会出现脚本内中断导致的半状态。
- 上层 Go 代码应检查返回值；`0` 应作为 stale message 或 lost ownership 处理，至少不要计为正常 retry/DLQ 成功。
- 增加单元测试覆盖 retry/DLQ 脚本返回 `0` 的行为。

### P1：Redis Stream 没有删除或裁剪策略，会长期增长

代码位置：

- `internal/lua/consumer.go`
- `consumer.go`

当前成功消费只 `XACK`，不会 `XDEL` 或 `XTRIM` Stream entry。retry/DLQ 路径也只 ack 原 Stream 消息，不删除 Stream entry。

影响：

- 长期运行后 Stream 会持续增长。
- payload cleanup 只能控制 payload hash，不能控制 Stream 内存。
- 文档目前强调“成功消费后默认清理 payload”，容易让使用者误以为 Redis 占用已完整受控。

建议：

- 引入可配置 Stream retention 策略，例如 `StreamDeleteOnAck`、`StreamMaxLenApprox` 或按时间/长度裁剪。
- 在 README 和 architecture 文档中明确 Stream retention 语义。

### P2：task ID duplicate 只在选中的 shard 内成立

代码位置：

- `producer.go`
- `internal/lua/enqueue.go`

当前 shard 选择逻辑：

```go
shardKey := task.ID
if task.IdempotencyKey != "" {
    shardKey = task.IdempotencyKey
}
```

duplicate 检测只检查该 shard 的 `payload` hash。如果同一个 `task.ID` 使用不同 `IdempotencyKey` 入队，可能落到不同 shard，从而绕过 duplicate 检测。

影响：

- 文档中“重复 task ID 返回稳定结果”的说法只在 shard key 稳定时成立。
- 如果用户认为 task ID 是全局唯一，会产生跨 shard 重复任务。

建议：

- 明确语义：task ID 唯一性是 per selected shard，还是全 queue 全局。
- 如果要求全 queue 全局唯一，shard 选择应固定使用 task ID，或引入独立 dedupe key。
- 如果要求 idempotency key 作为分片键，需要在文档中说明同一 task ID 必须保持相同 idempotency key。

### P2：Producer 允许写入不同于配置 queue 的 task.Queue

代码位置：

- `producer.go`

`prepareTask` 仅在 `task.Queue == ""` 时使用 `p.queue.Name`，没有拒绝显式传入的其他 queue 名称。这样一个使用 email 配置创建的 Producer 可以写入 sms queue 的 key，但仍使用 email 的 shard/max payload/default attempts 配置。

影响：

- 任务可能被写入没有对应 Scheduler/Consumer 的 queue。
- 配置语义不清晰，排查困难。

建议：

- 如果 Producer 是单 queue 实例，应拒绝 `task.Queue != options.Queue.Name`。
- 如果允许动态 queue，应调整 API 和文档，避免 QueueConfig 与 task.Queue 不一致。

### P2：payload 丢失会让 Consumer 消息长期卡 pending

代码位置：

- `consumer.go`

Consumer 收到 Stream 消息后必须从 payload hash 读取 envelope。若 payload 因人工误删、Redis eviction、历史 bug 或 cleanup 竞争丢失，`HGet` 返回错误，消息不会 ack，也不会进入 DLQ。

影响：

- pending recovery 会反复认领同一条坏消息。
- 队列可能出现无法自动恢复的 pending 毒消息。

建议：

- 增加 missing payload 策略，例如记录 tombstone DLQ、ack 并上报错误，或提供回调让业务决定。
- 文档中明确 Redis 必须禁用会驱逐队列 key 的 eviction 策略，或至少不要对 payload key 设置不受控 TTL/eviction。

### P2：race 测试被 fake client 数据竞争阻塞

代码位置：

- `consumer_test.go`

`fakeConsumerClient` 在 Consumer 并发测试中会被多个 goroutine 同时调用，但其内部 slices 没有 mutex 保护。

影响：

- `go test -race` 无法作为当前并发逻辑的验收命令。
- 后续真实并发问题可能被测试基础设施噪声掩盖。

建议：

- 给 fake client 的可变字段加 mutex。
- 或在并发测试中使用线程安全 recorder。
- 修复后重新运行 `go test -race . ./internal/rediskey ./internal/shard -count=1`。

## 5. 建议派发给开发 Agent 的任务

### Agent 1：修复 Consumer retry/DLQ stale ack 语义

目标：

- 调整 `RetryTask` 和 `MoveToDLQ` Lua：先 `XACK`，只有 ack 成功时才写入 retry/DLQ 状态。
- Go 层检查 Lua 返回值，明确处理 `0`。
- 增加单元测试覆盖 `XACK=0` 时不会写入替代状态。
- 更新架构文档中 retry/DLQ 原子操作顺序。

验收：

```bash
env GOWORK=off go test . -count=1
env GOWORK=off DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

### Agent 2：补齐 Stream retention 设计和实现

目标：

- 设计 Stream entry 删除或裁剪策略。
- 增加公开配置，默认策略需要谨慎选择。
- 成功、retry、DLQ 路径都要考虑 Stream 保留。
- 更新 README 和 docs。

验收：

- 新增单元测试验证 Stream 清理或裁剪命令被调用。
- 真实 Redis 集成测试验证消息处理后 Stream 长度符合策略。

### Agent 3：明确 Producer queue / duplicate 语义

目标：

- 明确 Producer 是否只能服务 `options.Queue.Name`。
- 明确 task ID 唯一性是 per shard 还是 per queue。
- 根据结论修改校验或文档。
- 覆盖同一 task ID + 不同 idempotency key 的测试。

验收：

```bash
env GOWORK=off go test . -count=1
```

### Agent 4：修复 race 测试基础设施

目标：

- 让 `fakeConsumerClient` 在并发测试下线程安全。
- 保持现有单元测试语义不变。
- 重新跑 race 测试。

验收：

```bash
env GOWORK=off go test -race . ./internal/rediskey ./internal/shard -count=1
```

## 6. 当前状态判断

可以认为当前代码已经完成了 MVP 级主链路，并且核心设计与文档大体一致。

不建议在修复 P1 和 Stream retention 前称为完整生产级实现。最优先的修复顺序是：

1. retry/DLQ `XACK=0` 竞争语义。
2. Stream retention。
3. Producer duplicate/queue 语义澄清。
4. race 测试基础设施。
