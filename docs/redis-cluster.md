# Redis Cluster 说明

本框架从 key 设计阶段就按 Redis Cluster 约束处理：所有 Lua 脚本和多 key 操作都限定在单个 queue shard 内。

## Key 规则

同一 queue shard 的所有 key 都使用相同 hash tag：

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
redq:{email:7}:delay
redq:{email:7}:payload
redq:{email:7}:stream
redq:{email:7}:dlq
redq:{email:7}:lease
```

这些 key 的 hash tag 都是：

```text
email:7
```

因此会落在同一个 Redis Cluster slot。

## Cluster 安全约束

- Lua 脚本只能接收同一个 queue shard 的 key。
- 跨 shard 操作必须拆成多个独立请求。
- Producer 先选择 shard，再写 payload hash 和 delay ZSet。
- Scheduler 每次只 claim 一个 shard，并只移动该 shard 的到期任务。
- Consumer 每次按 shard 读取、ack、retry、DLQ 或 pending recovery。
- DLQ replay 也只针对单个 shard 执行。

## 本地验证

验证 key 与 slot 规则：

```bash
env GOWORK=off go test ./internal/rediskey -count=1 -v
```

期望：

- key builder 生成固定格式。
- 同一 shard 的 delay/payload/stream/dlq/lease/meta key 共享 hash tag。
- 同一 shard 的所有 key 计算出的 Redis Cluster slot 相同。

## 微基准

运行本地 CPU 微基准：

```bash
env GOWORK=off go test -run '^$' -bench=. ./internal/rediskey ./internal/shard .
```

最近一次本机结果，环境为 darwin/arm64，Apple M5：

```text
BenchmarkBuilderForShard-10        305.0 ns/op
BenchmarkClusterSlot-10             35.64 ns/op
BenchmarkSelect-10                  13.00 ns/op
BenchmarkEncodeTaskEnvelope-10     316.1 ns/op
```

这些只是 CPU 微基准，不代表 Redis 吞吐、网络耗时或端到端延迟。

## 当前集成测试

当前真实 Redis 集成测试使用 standalone Redis：

```bash
env GOWORK=off DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

待补充：

- 多节点 Redis Cluster docker compose。
- Redis Cluster 环境下的 Producer/Scheduler/Consumer 端到端集成测试。
- 多 shard 并发调度与消费测试。
