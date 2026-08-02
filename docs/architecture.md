# 架构说明

## 目标

本框架目标是提供一个可嵌入 Go 服务的生产级延迟队列基础设施，使用 Redis ZSet + Redis Stream 实现延时存储、到期调度、消费组消费、失败重试和死信队列。

核心链路：

```text
Producer
  -> Redis ZSet
  -> Scheduler
  -> Redis Stream
  -> Consumer Group
  -> Business Handler
```

## 设计原则

- Redis Cluster 安全：所有多 key 操作限制在同一个 queue shard。
- At-Least-Once 优先：允许重复投递，但不静默丢任务。
- 业务幂等优先：框架提供 task ID、idempotency key、attempt 等辅助字段。
- 分片调度：每个 Scheduler 通过 lease 抢占 shard。
- 批量处理：Scheduler 和 Consumer 都按 batch 工作。
- 故障恢复内建：pending recovery、retry、DLQ 是主链路能力。

## 组件职责

### Producer

负责：

- 校验任务。
- 生成任务 ID。
- 根据 task ID 选择 shard。
- 编码 task envelope。
- 写入 payload hash。
- 写入 delay ZSet。
- 对重复 task ID 返回稳定结果。
- 取消仍在 delay ZSet 中的未到期任务。
- 拒绝写入与 Producer 配置不一致的 queue。

Producer 不直接执行任务，也不直接把延时任务写入 Stream。

### Scheduler

负责：

- 抢占 shard lease。
- 按 lease 续租。
- 批量扫描到期任务。
- 通过 Lua 原子移动 ZSet -> Stream。
- 多实例运行时避免同一 shard 被多个 Scheduler 同时调度。

Scheduler 不执行业务 Handler。

### Consumer

负责：

- 创建 Consumer Group。
- 通过 `XREADGROUP` 读取 Stream。
- 从 payload hash 还原任务。
- 执行业务 Handler。
- 成功后 ack，并按策略清理 payload。
- ack 成功后默认删除原 Stream entry，避免 Stream 长期增长。
- 失败后进入 retry 或 DLQ。
- 通过 `XAUTOCLAIM` 恢复 pending 消息。
- payload 缺失时默认写入 DLQ tombstone，避免消息长期卡 pending。

### DLQ

负责：

- 查询死信消息。
- 单条 replay。
- 批量 replay。
- replay 时重置 attempt 和 last_error。

## Redis 数据模型

同一个 queue shard 的 key：

```text
redq:{<queue>:<shard>}:delay
redq:{<queue>:<shard>}:payload
redq:{<queue>:<shard>}:stream
redq:{<queue>:<shard>}:dlq
redq:{<queue>:<shard>}:lease
redq:{<queue>:<shard>}:meta
```

数据结构：

- delay ZSet
  - member: task ID
  - score: `run_at_unix_milli`
- payload hash
  - field: task ID
  - value: JSON task envelope
- stream
  - fields: task ID、queue、shard、scheduled_at
- dlq stream
  - fields: task ID、error、failed_at
  - payload 缺失 tombstone 会额外写入 `missing_payload=1`
- lease key
  - value: Scheduler instance ID
  - ttl: lease TTL

## 原子操作

### Enqueue

通过 Lua 完成：

```text
HEXISTS payload task_id
HSET payload task_id envelope
ZADD delay run_at task_id
```

如果 payload 已存在，返回 duplicate，不覆盖已有任务。

### Cancel

通过 Lua 完成：

```text
ZREM delay task_id
HDEL payload task_id
```

只有任务仍在 delay ZSet 中时才删除 payload，并返回 canceled。已经进入 Stream、pending、success、retry 或 DLQ 的任务不会被 Cancel 删除。

### 调度到期任务

通过 Lua 完成：

```text
ZRANGEBYSCORE delay -inf now LIMIT 0 batch
ZREM delay task_id
XADD stream * task_id ...
```

只有成功从 ZSet 删除的任务才会写入 Stream。

### 成功消费

默认通过 Lua 完成：

```text
XPENDING stream group message_id message_id 1
XACK stream group message_id
HDEL payload task_id
XDEL stream message_id
```

只有消息仍属于当前 consumer 时才 ack。只有 ack 成功才删除 payload 和原 Stream entry。`StreamRetentionKeep` 会跳过 `XDEL`，`PayloadCleanupNever` 会跳过 `HDEL`。

### Retry

通过 Lua 完成：

```text
XPENDING stream group message_id message_id 1
HSET payload task_id updated_envelope
ZADD delay next_run_at task_id
XACK stream group message_id
XDEL stream message_id
```

先校验 pending owner，只有当前 consumer 仍拥有消息时才写入 retry 状态并 ack 原消息。stale 消息不会写回 payload 或 delay ZSet。

### DLQ

通过 Lua 完成：

```text
XPENDING stream group message_id message_id 1
HSET payload task_id failed_envelope
XADD dlq * task_id error failed_at
XACK stream group message_id
XDEL stream message_id
```

先校验 pending owner，只有当前 consumer 仍拥有消息时才写入 DLQ 状态并 ack 原消息。stale 消息不会写回 payload 或 DLQ。

### Payload 缺失隔离

默认通过 Lua 完成：

```text
XPENDING stream group message_id message_id 1
XADD dlq * task_id error failed_at missing_payload 1
XACK stream group message_id
XDEL stream message_id
```

这种 DLQ tombstone 可以通过 `ListMessages` 查询，但由于没有 payload envelope，不能 replay。若配置 `MissingPayloadKeepPending`，Consumer 会返回 `ErrMissingPayload` 并保留 pending，供人工排查。

### DLQ Replay

通过 Lua 完成：

```text
XDEL dlq dlq_message_id
HSET payload task_id replay_envelope
ZADD delay run_at task_id
```

只有成功删除 DLQ 消息后才写回 delay ZSet，降低重复 replay 风险。

## 状态流转

```text
delay ZSet
  -> stream
  -> pending
  -> success + ack + payload cleanup + stream cleanup
```

失败时：

```text
pending
  -> retry delay ZSet
  -> stream
  -> pending
```

耗尽重试：

```text
pending
  -> DLQ stream
```

DLQ replay：

```text
DLQ stream
  -> delay ZSet
```

## 生产注意事项

- Handler 必须幂等。
- 多实例 Consumer 不要复用同一个 `ConsumerName`；默认留空会自动生成唯一名称。
- `PendingMinIdle` 应大于 Handler 正常最大耗时。
- `ShardCount` 线上启用后不要随意变更。
- Redis Cluster 下不要跨 shard 写 Lua。
- payload 大小必须受控。
- DLQ replay 前应先确认业务问题已修复。
- 成功 payload 默认会清理，审计需求需要显式开启保留策略。
- 原 Stream entry 默认随 ack 删除，审计需求需要显式设置 `StreamRetentionKeep` 并规划裁剪策略。
- payload 缺失默认进入 DLQ tombstone，tombstone 不支持 replay。
