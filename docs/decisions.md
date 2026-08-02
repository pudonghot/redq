# 决策记录

本文档记录会影响公开 API、Redis 存储布局、运行语义和开发约束的重要决策。

## 待确认

当前没有基础决策待确认。

## 已确认

### 1. Go Module 路径

```text
github.com/pudonghot/redq
```

原因：

- 已由用户确认。
- 与当前仓库目录名一致。

### 2. Redis 客户端

```text
github.com/redis/go-redis/v9
```

原因：

- 支持 standalone Redis、Sentinel 和 Redis Cluster。
- 支持 Redis Stream、Lua、Consumer Group 等本框架需要的能力。

### 3. 序列化格式

```text
JSON
```

原因：

- v1 阶段便于调试和人工排查 Redis 中的 payload envelope。
- 避免在 API 尚未稳定前引入 protobuf schema 维护成本。

### 4. 最低 Go 版本

```text
Go 1.24+
```

原因：

- 当前 `go.mod` 声明为 `go 1.24`。
- 当前直接依赖 go-redis v9.20.0 声明最低 Go 1.24；本地验证环境为 Go 1.26.4。
- 如果未来部署环境要求更低版本，可以再单独评估回退成本。

### 5. 公开包名

```text
redq
```

原因：

- 简短、明确。
- 与框架领域语义一致。

### 6. 任务 ID 生成

```text
UUIDv7，通过 github.com/gofrs/uuid/v5 生成
```

原因：

- UUIDv7 具备时间有序特性，方便排查和一定程度改善存储局部性。
- ID 生成器通过 `IDGenerator` 可注入，业务可以替换。

### 7. 投递语义

```text
At-Least-Once
```

原因：

- Redis Stream Consumer Group 与 pending recovery 天然适合至少一次投递。
- Exactly-Once 无法仅靠队列框架保证，业务侧必须做幂等。

### 8. 成功消费后的 payload 策略

默认：

```text
PayloadCleanupOnSuccess
```

原因：

- 成功消费后删除 payload，避免 Redis hash 长期增长。
- 如业务需要审计或调试，可配置 `PayloadCleanupNever`。

### 9. Stream retention 策略

默认：

```text
StreamRetentionDeleteOnAck
```

原因：

- Redis Stream entry 即使 `XACK` 后也会保留，不删除会导致长期增长。
- 成功、retry、DLQ、缺失 payload 隔离路径统一在 ack 成功后删除原 Stream entry。
- 如业务需要保留 Stream entry 供审计或外部裁剪，可配置 `StreamRetentionKeep`。

### 10. stale pending 消息处理

默认：

```text
ack/retry/DLQ Lua 先通过 XPENDING 校验当前 consumer 是否仍拥有消息。
```

原因：

- `XAUTOCLAIM` 可能把 stale pending 消息转移给其他 consumer。
- 旧 consumer 结束后不能继续写 retry 或 DLQ 状态，否则可能覆盖新 consumer 的处理结果。
- Lua 返回 `0` 时框架视为 `ErrStaleMessage`，消费计数不增加，并继续处理同批其他消息。

### 11. payload 缺失策略

默认：

```text
MissingPayloadMoveToDLQ
```

原因：

- payload 被人工删除、eviction 或历史 bug 破坏时，原 Stream 消息不能长期卡在 pending。
- 默认写入一条 `missing_payload=1` 的 DLQ tombstone 并 ack 原消息。
- tombstone 可查询但不能 replay，因为框架无法恢复缺失的业务 payload。
- 如需保留现场排查，可配置 `MissingPayloadKeepPending`。

### 12. Producer 队列和分片语义

默认：

```text
一个 Producer 实例只写一个配置 queue，shard 选择只使用 Task.ID。
```

原因：

- 避免 `ProducerOptions.Queue` 和 `Task.Queue` 不一致导致 key 落点不可预测。
- duplicate 检测基于同 shard 的 payload hash，固定使用 `Task.ID` 分片可以避免同一 task ID 因 `IdempotencyKey` 变化跨 shard 漏检。
- `Task.IdempotencyKey` 保留为业务幂等元数据，不参与框架内部分片。

### 13. DLQ Replay 语义

默认：

```text
Replay 时重置 Attempt=0，清空 LastError，重新进入 delay ZSet。
```

原因：

- 符合“修复问题后重新投递”的常见运维语义。
- replay 使用 Lua 先 `XDEL` DLQ 消息，再写回 payload 和 delay ZSet，降低重复 replay 风险。

### 14. 未到期任务取消语义

默认：

```text
Producer.Cancel 只取消仍在 delay ZSet 中的任务。
```

原因：

- 任务仍在 delay ZSet 中时，还没有进入 Consumer Group 处理链路，可以安全删除 delay member 和 payload envelope。
- 任务已经进入 Stream 后，payload 可能正在被 Consumer 读取或 pending recovery 处理，此时 Cancel 不删除 Stream entry 或 payload。
- 业务侧如果需要取消已进入 Stream 的任务，应在 Handler 中使用业务状态或幂等 token 做二次校验。
