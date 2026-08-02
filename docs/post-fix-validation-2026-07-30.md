# 生产化修复后二次验证结果

验证日期：2026-07-30

## 1. 结论

`current-design-validation-2026-07-30.md` 中列出的主要问题已经基本落地修复：

- retry / DLQ stale ack 风险已通过 Lua 内 `XPENDING` owner 校验和 Go 层 `ErrStaleMessage` 处理收敛。
- Stream retention 已新增，默认 ack 后删除原 Stream entry。
- payload 缺失已新增隔离策略，默认写 DLQ tombstone，避免消息长期 pending。
- Producer 已收紧为单 queue 实例，并固定按 `Task.ID` 分片。
- Consumer 并发测试 fake client race 已修复，race 测试通过。

当前主链路、真实 Redis 集成测试、race 测试和 gopls 诊断均通过。剩余主要不是“代码跑不通”的问题，而是生产语义边界：默认 `StreamRetentionDeleteOnAck` 与同一 Stream 上多个 Consumer Group 不兼容，需要明确只支持单业务 group，或调整默认 retention 策略。

## 2. 验证命令

### 全量测试

```bash
env GOWORK=off go test ./... -count=1
```

结果：通过。

### Race 测试

```bash
env GOWORK=off go test -race . ./internal/rediskey ./internal/shard -count=1
```

结果：通过。

### Redis key / shard 测试

```bash
env GOWORK=off go test ./internal/rediskey ./internal/shard -count=1 -v
```

结果：通过。

### 真实 Redis 集成测试

```bash
env GOWORK=off DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

结果：通过。

覆盖测试：

- `TestProducerEnqueueRedis`
- `TestSchedulerMovesDueTaskRedis`
- `TestProducerSchedulerConsumerRedis`
- `TestConsumerRetryRedis`
- `TestConsumerDLQAndReplayRedis`
- `TestConsumerMissingPayloadMovesToDLQRedis`

### gopls 诊断

结果：10 个 package 均无诊断问题。

## 3. 已确认修复项

### 3.1 retry / DLQ stale ack 风险

代码位置：

- `internal/lua/consumer.go`
- `consumer.go`

验证结果：

- `RetryTask`、`AckTask`、`MoveToDLQ`、`MoveMissingPayloadToDLQ` 都先通过 `XPENDING stream group message_id message_id 1` 校验消息仍属于当前 consumer。
- Lua 返回 `0` 时，Go 层统一转为 `ErrStaleMessage`。
- `handleMessages` 会跳过 stale message，不计入 handled，也不中断同批其他消息。
- Redis Lua 是单线程原子执行，`XPENDING` 校验和后续状态写入之间不会被其他 consumer 插入。

剩余建议：

- 增加一个真实 Redis 集成测试，模拟 Consumer A 读取 pending 后 Consumer B `XAUTOCLAIM`，再让 A 走 ack/retry/DLQ，验证 A 返回 stale 且不会写 retry/DLQ 状态。

### 3.2 Stream retention

代码位置：

- `stream_retention.go`
- `consumer.go`
- `internal/lua/consumer.go`

验证结果：

- 默认 `StreamRetentionDeleteOnAck`。
- 成功、retry、DLQ、missing payload 隔离路径都会把 `delete_stream` 传入 Lua。
- Lua 只在 `XACK == 1` 且 `delete_stream == 1` 时 `XDEL` 原 Stream entry。
- `StreamRetentionKeep` 能跳过 `XDEL`。

需要注意：

- `XDEL` 删除的是 Stream entry 本身，不是只删除当前 Consumer Group 的 pending 状态。
- 如果同一 queue/stream 上存在多个 Consumer Group，第一个完成 ack 的 group 会删除 entry，其他 group 可能无法再消费该消息，或在 pending recovery 时遇到已删除 entry。

建议：

- 如果框架语义是“一个 queue 只对应一个业务 Consumer Group”，应在 README、architecture、decisions 中明确写成生产约束。
- 如果要支持多个 Consumer Group，建议把默认改为 `StreamRetentionKeep`，并增加 `XTRIM MAXLEN/MINID` 之类的外部 retention 策略，或只在确认所有 group 都处理完后再删除。

### 3.3 payload 缺失隔离

代码位置：

- `missing_payload.go`
- `consumer.go`
- `dlq.go`

验证结果：

- 默认 `MissingPayloadMoveToDLQ` 会写入 `missing_payload=1` 的 DLQ tombstone。
- missing payload 路径不会调用业务 Handler。
- tombstone 可通过 `ListMessages` 查询，返回最小 Task 信息。
- tombstone replay 会返回 `ErrMissingPayload`，不会创建无 payload 任务。
- 可配置 `MissingPayloadKeepPending` 保留现场，并返回 `ErrMissingPayload`。

建议：

- tombstone 的 `Task.Queue` 当前由 DLQ 管理器配置推导，若未来允许跨 queue 管理 DLQ，需要从 DLQ Stream 字段优先读取 queue。

### 3.4 Producer queue / duplicate 语义

代码位置：

- `producer.go`

验证结果：

- Producer 只允许写入自身 `QueueConfig.Name`。
- `Task.Queue` 为空时补齐 Producer queue。
- 显式传入不同 queue 会本地返回 `ValidationError`，不会访问 Redis。
- shard 选择固定使用 `Task.ID`，`IdempotencyKey` 不再影响内部 shard。

效果：

- 同一 task ID 不会因为不同 idempotency key 落到不同 shard。
- duplicate 检测语义从“选中 shard 内稳定”收紧为“同一 queue 下按 task ID 稳定”。

### 3.5 Race 测试基础设施

代码位置：

- `consumer_test.go`

验证结果：

- `fakeConsumerClient` 已加 mutex。
- `recordingHandler` 也加了 mutex。
- `go test -race` 通过。

## 4. 新发现或仍建议优化的点

### P1：默认 Stream XDEL 与多个 Consumer Group 冲突

当前默认 `StreamRetentionDeleteOnAck` 适合“一个 queue 对应一个业务 Consumer Group”的设计。若用户在同一个 Stream 上创建多个 group，例如一个业务处理 group 和一个审计/旁路 group，第一个 group ack 后会 `XDEL`，另一个 group 会丢失原 Stream entry。

建议优先做出明确产品决策：

- 方案 A：明确不支持多个业务 Consumer Group 共享同一 queue stream，保留当前默认。
- 方案 B：默认改为 `StreamRetentionKeep`，把 Stream 控制交给 `XTRIM`、后台清理或运维侧 retention。
- 方案 C：实现 group-aware retention，但这会明显增加复杂度。

### P2：旧验证报告已变成历史快照

`docs/current-design-validation-2026-07-30.md` 仍保留修复前的问题描述，包括 “不建议直接标记为生产级完成”、`XACK=0` 风险、Stream 未删除、Producer queue mismatch、race 测试失败等。

建议：

- 在旧报告顶部增加醒目标注：该报告是修复前快照，当前状态以 `production-readiness-fixes-2026-07-30.md` 和本复验文档为准。
- 或把旧报告移动到历史审计目录。

### P2：缺少真实 Redis stale ownership 集成测试

当前已有 fake client 覆盖 Lua 返回 `0` 后 Go 层行为，但还没有用真实 Redis 验证 `XPENDING` owner 变化后的脚本返回值和副作用。

建议新增集成测试：

1. Consumer A `XREADGROUP` 读到消息但不 ack。
2. 等待或设置足够 idle 后 Consumer B `XAUTOCLAIM` 认领该消息。
3. A 对原 message ID 调用 ack/retry/DLQ 脚本。
4. 断言返回 `ErrStaleMessage`，且 payload、delay、DLQ、stream 状态没有被 A 误写。

### P2：缺少多节点 Redis Cluster 集成测试

当前 Redis Cluster slot 和 hash tag 规则已有单元测试覆盖，但还需要在真实多节点 Redis Cluster 中验证 Producer、Scheduler、Consumer、DLQ replay 等端到端路径。

建议覆盖：

- 同一 queue shard 的 Lua 多 key 操作不跨 slot。
- 多 shard 并发调度与消费。
- 集群重定向或节点拓扑变化下的客户端行为。

### P2：缺少压测和观测能力

当前已有本地 CPU 微基准，但还缺少端到端吞吐、延迟、重试/DLQ 比例和 Redis 内存占用报告。

建议补充：

- Producer/Scheduler/Consumer 端到端压测。
- Redis ZSet、payload hash、Stream、DLQ 的内存占用统计。
- Prometheus metrics、structured logger hook、OpenTelemetry tracing hook。

### P3：Stream retention 只有 delete/keep 两档

当前两档策略已经解决 MVP 问题，但生产环境常见需求是保留最近 N 条或最近一段时间，便于排障和观测。

建议后续增加：

- `StreamRetentionTrimMaxLen`
- `StreamRetentionTrimMinID`
- 或独立后台 cleaner，由业务按 queue/shard 执行裁剪。

## 5. 当前生产可用性判断

在以下约束成立时，当前实现可以视为具备较完整的生产主链路：

- 每个 queue stream 只使用一个业务 Consumer Group。
- ConsumerName 不手工复用；留空自动生成或由部署系统保证唯一。
- 业务 Handler 保持幂等。
- Redis key 不使用会驱逐 payload/delay/stream/dlq 的 eviction 策略。

如果需要多个 Consumer Group 共享同一个 Stream，当前默认 retention 策略需要先调整。
