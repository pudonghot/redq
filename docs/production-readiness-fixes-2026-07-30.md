# 生产化问题修复记录 2026-07-30

本文档记录对 `current-design-validation-2026-07-30.md` 中主要发现的处理结果。

## 已修复

### retry/DLQ stale ack 风险

处理：

- `RetryTask`、`MoveToDLQ`、成功 ack Lua 都会先通过 `XPENDING` 校验当前 pending owner。
- 如果消息已经被其他 consumer reclaim 或已不在 PEL 中，Lua 返回 `0`。
- Go 层将返回 `0` 识别为 `ErrStaleMessage`，不计入本轮成功处理，也不会中断同批其他消息。
- owner 校验依赖 `ConsumerName`，多实例不要手工复用同一个名称；默认留空会自动生成唯一名称。

验证：

- `TestRedisConsumerRunOnceSkipsStaleRetryResult`
- `TestRedisConsumerRunOnceSkipsStaleDLQResult`

### Redis Stream retention

处理：

- 新增 `StreamRetentionPolicy`。
- 默认 `StreamRetentionDeleteOnAck`，成功、retry、DLQ、payload 缺失隔离路径在 ack 成功后删除原 Stream entry。
- 如需审计原 Stream entry，可配置 `StreamRetentionKeep`，但需要业务自行规划裁剪。

验证：

- `TestRedisConsumerRunOnceHandlesAndAcks`
- `TestRedisConsumerRunOnceCanKeepStreamEntry`
- `TestProducerSchedulerConsumerRedis`
- `TestConsumerRetryRedis`
- `TestConsumerDLQAndReplayRedis`

### Producer duplicate/queue 语义

处理：

- Producer 固定按 `Task.ID` 选择 shard。
- `Task.IdempotencyKey` 只作为业务幂等元数据透传，不参与内部分片。
- Producer 是单 queue 实例，显式传入不同于配置的 `Task.Queue` 会被拒绝。

验证：

- `TestRedisProducerEnqueueRejectsQueueMismatch`
- `TestRedisProducerEnqueueShardsByTaskIDOnly`

### payload 缺失 pending 风险

处理：

- 新增 `MissingPayloadPolicy`。
- 默认 `MissingPayloadMoveToDLQ`：payload 缺失时写入 `missing_payload=1` 的 DLQ tombstone，ack 并删除原 Stream entry。
- 可配置 `MissingPayloadKeepPending` 保留 pending 并返回 `ErrMissingPayload`。
- DLQ tombstone 可查询，但不能 replay。

验证：

- `TestRedisConsumerRunOnceMovesMissingPayloadToDLQ`
- `TestRedisConsumerRunOnceCanKeepMissingPayloadPending`
- `TestRedisDLQListMessagesSupportsMissingPayloadTombstone`
- `TestRedisDLQReplayMessageRejectsMissingPayloadTombstone`
- `TestConsumerMissingPayloadMovesToDLQRedis`

### race 测试基础设施

处理：

- `fakeConsumerClient` 增加互斥锁，保护并发测试中的 eval、ack、claim、payload 访问。

验证：

```bash
env GOWORK=off go test -race . ./internal/rediskey ./internal/shard -count=1
```

## 本次验证命令

普通测试：

```bash
env GOWORK=off go test ./... -count=1
```

race 测试：

```bash
env GOWORK=off go test -race . ./internal/rediskey ./internal/shard -count=1
```

真实 Redis 集成测试：

```bash
env GOWORK=off DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

## 仍待完善

- Redis Cluster 多节点真实集成测试。
- 真实 Redis stale ownership 集成测试，覆盖 `XAUTOCLAIM` 后旧 owner 的 ack/retry/DLQ 行为。
- 端到端压测和 Redis 内存占用报告。
- Prometheus metrics、structured logger hook、OpenTelemetry tracing hook。
- Stream 长度裁剪策略目前只提供 ack 后删除和保留两种模式，尚未提供 `XTRIM MAXLEN` 策略。
