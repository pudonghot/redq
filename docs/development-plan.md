# 开发计划

## 1. 项目目标

构建一个 Go 语言生产级延迟队列框架：

```text
Producer
  -> Redis ZSet
  -> Scheduler
  -> Redis Stream
  -> Consumer Group
  -> Business Handler
```

目标能力：

- 支持百万到亿级延时任务。
- 支持 Redis Cluster。
- 支持多实例水平扩容。
- 提供 At-Least-Once 投递语义。
- 支持业务幂等接入。
- 支持自动重试。
- 支持死信队列。
- 支持分片调度。
- 支持故障恢复。

## 2. 非目标

当前阶段不做：

- Exactly-Once 业务执行保证。
- 非 Redis 存储后端。
- Web 管理后台。
- 跨 Redis Cluster slot 的 Lua 脚本。
- 无限大 payload 存储。

## 3. 当前状态

已完成：

- Go module 和基础目录。
- Redis client 配置。
- Producer。
- 未到期任务取消。
- Scheduler。
- Consumer。
- Retry。
- DLQ。
- DLQ 查询和批量 replay。
- Pending recovery。
- 成功消费 payload cleanup。
- Stream entry 默认 retention cleanup。
- payload 缺失 DLQ tombstone。
- stale pending owner 校验。
- Producer 单队列语义和按 task ID 分片。
- Redis Cluster key slot 校验。
- 单元测试和真实 Redis 集成测试。

待完善：

- 多节点 Redis Cluster 集成测试。
- 真实 Redis stale ownership 集成测试。
- 端到端压测和容量评估。
- Prometheus metrics。
- structured logger hook。
- OpenTelemetry tracing hook。
- 更完整的管理 API。

## 4. 阶段计划

### Phase 0：工程基础

状态：已完成。

交付：

- `go.mod`
- 基础 package layout
- 配置类型
- Redis client 创建
- README
- docker compose
- 单元测试基础

验收：

- `env GOWORK=off go test ./...` 通过。

### Phase 1：Producer 与延时存储

状态：已完成。

交付：

- `Task`
- `Producer`
- UUIDv7 task ID
- shard 选择
- Redis key builder
- JSON task envelope
- enqueue Lua
- duplicate 检测
- cancel Lua

验收：

- payload 写入 hash。
- task ID 写入 delay ZSet。
- ZSet score 等于 runAt 毫秒时间。
- 重复 task ID 返回 `Duplicate=true`。
- payload 超限不会访问 Redis。
- 未到期任务 cancel 后会从 delay ZSet 和 payload hash 删除。
- 已进入 Stream 的任务 cancel 返回未取消，不删除 Stream entry 或 payload。

### Phase 2：Scheduler

状态：已完成。

交付：

- Scheduler loop。
- shard lease claim/renew/release。
- due task 批量迁移。
- ZSet -> Stream Lua。

验收：

- 抢到 lease 的 shard 会被调度。
- 未抢到 lease 的 shard 不调度。
- 到期任务进入 Stream。
- 原 ZSet 中该 task ID 被移除。

### Phase 3：Consumer Group

状态：已完成。

交付：

- Consumer Group 创建。
- `XREADGROUP` 消费。
- payload hash 读取。
- Handler 执行。
- 成功 ack。
- payload cleanup。
- Stream retention cleanup。
- payload 缺失隔离。
- Consumer 并发控制。

验收：

- Handler 收到正确 task。
- 成功后 ack。
- 默认成功后删除 payload。
- `PayloadCleanupNever` 可保留 payload。
- ack 成功后默认删除原 Stream entry。
- `StreamRetentionKeep` 可保留原 Stream entry。
- payload 缺失默认进入 DLQ tombstone。
- `Concurrency` 能限制并发处理数量。

### Phase 4：Retry、DLQ、Recovery

状态：已完成。

交付：

- `RetryPolicy`
- 固定间隔重试
- 指数退避重试
- attempt/last_error 跟踪
- retry Lua
- DLQ Lua
- pending recovery
- DLQ list
- DLQ single replay
- DLQ batch replay
- stale pending owner 校验

验收：

- Handler 失败且未耗尽次数时重新进入 delay ZSet。
- Handler 失败且达到最大次数时进入 DLQ。
- pending 消息可通过 `XAUTOCLAIM` 恢复。
- DLQ replay 后 attempt 重置为 0。
- DLQ replay 后 last_error 清空。
- stale retry/DLQ 返回不会计为成功处理。

### Phase 5：Redis Cluster 与规模验证

状态：部分完成。

已完成：

- Redis Cluster slot 计算。
- 同 shard key slot 单元测试。
- key/shard/envelope 微基准。
- Redis Cluster 说明文档。

待完成：

- 多节点 Redis Cluster docker compose。
- Redis Cluster 环境下的 Producer/Scheduler/Consumer 集成测试。
- 多 shard 并发调度测试。
- Producer/Scheduler/Consumer 端到端压测。
- Redis 内存占用评估。

### Phase 6：生产化增强

状态：待开始。

计划交付：

- Prometheus metrics。
- structured logger hook。
- OpenTelemetry tracing hook。
- 运行时统计。
- 更丰富的 DLQ 运维 API。
- queue pause/resume。
- 压测报告。

## 5. 开发注意事项

- root package `redq` 是公开 API，修改时要考虑兼容性。
- `internal/lua` 中的脚本必须保持 Redis Cluster 单 slot。
- ack/retry/DLQ 路径必须先校验 pending owner，stale 消息不能写替代状态。
- Consumer 成功路径默认清理 payload，避免 Redis 内存泄漏。
- Consumer 默认在 ack 后删除原 Stream entry，审计场景需要显式配置保留并自行裁剪。
- Handler 必须幂等。
- `PendingMinIdle` 不能小于业务 Handler 的正常耗时。
- shard 数量上线后应固定，避免任务归属变化。
- 集成测试必须使用独立 namespace，并清理测试 key。

## 6. 常用命令

普通测试：

```bash
env GOWORK=off go test ./...
```

race 测试：

```bash
env GOWORK=off go test -race . ./internal/rediskey ./internal/shard -count=1
```

真实 Redis 集成测试：

```bash
env GOWORK=off DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

微基准：

```bash
env GOWORK=off go test -run '^$' -bench=. ./internal/rediskey ./internal/shard .
```
