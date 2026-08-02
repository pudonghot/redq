# redq

[![Go](https://img.shields.io/badge/Go-1.24+-00ADD8?logo=go)](https://go.dev/)
[![Redis](https://img.shields.io/badge/Redis-ZSet%20%2B%20Stream-DC382D?logo=redis)](https://redis.io/)
[![Delivery](https://img.shields.io/badge/Delivery-At--Least--Once-blue)](#delivery-semantics)

[中文文档](README.zh-CN.md)

redq is a production-oriented delay queue for Go, built on Redis.

The name means **Redis delay queue** and also evokes **re-dq**: a focused take on delay queues with Redis-native building blocks.

redq stores delayed tasks in Redis ZSets, moves due tasks into Redis Streams, and consumes them through Redis Stream Consumer Groups. It is designed for services that need delayed execution, retry orchestration, dead-letter handling, Redis Cluster-safe keys, and predictable operational semantics.

```text
Producer -> Redis ZSet -> Scheduler -> Redis Stream -> Consumer Group -> Handler
```

## Highlights

- Redis-backed delayed task scheduling.
- Redis Cluster-safe key layout with one hash tag per queue shard.
- Multi-shard queues for horizontal scale.
- Scheduler shard leasing and renewal.
- Redis Stream Consumer Group delivery.
- Bounded consumer concurrency.
- At-least-once delivery with explicit idempotency guidance.
- Automatic retry with fixed or exponential backoff.
- Dead-letter queue listing, single-message replay, and batch replay.
- Pending message recovery through `XAUTOCLAIM`.
- Payload storage separated from ZSet and Stream entries.
- Payload cleanup on successful ack by default.
- Stream entry deletion on successful ack by default.
- Missing-payload isolation through DLQ tombstones.
- Lua scripts that verify pending ownership before ack, retry, or DLQ transitions.
- Unit, integration, race, and benchmark coverage.

## Installation

```bash
go get github.com/pudonghot/redq
```

redq requires Go 1.24+ and Redis with ZSet, Stream, Consumer Group, Lua, and `XAUTOCLAIM` support.

## Quick Start

Start a local Redis:

```bash
docker compose up -d redis
```

The local Docker Compose Redis password is:

```text
123456
```

Create a queue, enqueue a task, run the scheduler, and consume due tasks:

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/pudonghot/redq"
)

type EmailHandler struct{}

func (EmailHandler) Handle(ctx context.Context, task *redq.Task) error {
	fmt.Printf("handle task=%s payload=%s\n", task.ID, string(task.Payload))
	return nil
}

func main() {
	ctx := context.Background()

	client, err := redq.NewRedisClient(redq.RedisConfig{
		Addrs:    []string{"localhost:6379"},
		Password: "123456",
	})
	if err != nil {
		panic(err)
	}
	defer client.Close()

	queue := redq.QueueConfig{
		Name:            "email",
		Shards:          16,
		MaxPayloadBytes: 256 * 1024,
		DefaultAttempts: 3,
	}

	producer, err := redq.NewProducer(client, redq.ProducerOptions{
		Namespace: "redq",
		Queue:     queue,
	})
	if err != nil {
		panic(err)
	}

	result, err := producer.Enqueue(ctx, redq.Task{
		Payload:        []byte(`{"user_id":123,"template":"welcome"}`),
		RunAt:          time.Now().Add(5 * time.Minute),
		IdempotencyKey: "email:welcome:123",
	})
	if err != nil {
		panic(err)
	}

	scheduler, err := redq.NewScheduler(client, redq.SchedulerOptions{
		Namespace:  "redq",
		Queue:      queue,
		InstanceID: "scheduler-1",
		BatchSize:  100,
		LeaseTTL:   10 * time.Second,
	})
	if err != nil {
		panic(err)
	}

	consumer, err := redq.NewConsumer(client, EmailHandler{}, redq.ConsumerOptions{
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
		panic(err)
	}

	go func() { _ = scheduler.Start(ctx) }()
	go func() { _ = consumer.Start(ctx) }()

	fmt.Println("enqueued", result.TaskID)
	select {}
}
```

## Core API

### Producer

```go
producer, err := redq.NewProducer(redisClient, redq.ProducerOptions{
	Namespace: "redq",
	Queue:     redq.DefaultQueueConfig("email"),
})

result, err := producer.Enqueue(ctx, redq.Task{
	Payload:        []byte(`{"kind":"welcome"}`),
	RunAt:          time.Now().Add(10 * time.Minute),
	MaxAttempts:    3,
	IdempotencyKey: "email:welcome:123",
})
```

Cancel a task that has not yet reached the stream:

```go
cancelResult, err := producer.Cancel(ctx, result.TaskID)
```

`Cancel` only removes tasks that are still in the delay ZSet. Once a task has entered a Redis Stream, it should be handled with application-level idempotency.

### Scheduler

```go
scheduler, err := redq.NewScheduler(redisClient, redq.SchedulerOptions{
	Namespace:  "redq",
	Queue:      redq.DefaultQueueConfig("email"),
	InstanceID: "scheduler-1",
	BatchSize:  100,
	LeaseTTL:   10 * time.Second,
})

err = scheduler.Start(ctx)
```

Schedulers can run in multiple instances. Shard leases ensure that only one scheduler owns a shard at a time.

### Consumer

```go
type Handler struct{}

func (Handler) Handle(ctx context.Context, task *redq.Task) error {
	// Make this operation idempotent.
	return nil
}

consumer, err := redq.NewConsumer(redisClient, Handler{}, redq.ConsumerOptions{
	Namespace:      "redq",
	Queue:          redq.DefaultQueueConfig("email"),
	Group:          "email-workers",
	ConsumerName:   "consumer-1",
	ReadCount:      10,
	Concurrency:    8,
	PendingMinIdle: 30 * time.Second,
	RetryPolicy:    redq.ExponentialRetryPolicy{
		Initial:    time.Second,
		Max:        time.Minute,
		Multiplier: 2,
	},
})

err = consumer.Start(ctx)
```

### DLQ

```go
dlq, err := redq.NewDLQ(redisClient, redq.DLQOptions{
	Namespace: "redq",
	Queue:     redq.DefaultQueueConfig("email"),
})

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

## Delivery Semantics

redq provides **at-least-once** delivery. It does not promise exactly-once execution.

Applications must make handlers idempotent. Good idempotency inputs include:

- `Task.ID`
- `Task.IdempotencyKey`
- a business identifier inside `Task.Payload`

Duplicate delivery can happen when:

- a handler succeeds but the process crashes before `XACK`;
- a pending message is reclaimed by another consumer;
- a network error makes a Redis command result ambiguous;
- handler execution exceeds the configured pending idle threshold.

## Redis Data Model

All keys for a queue shard share the same Redis Cluster hash tag:

```text
redq:{<queue>:<shard>}:delay
redq:{<queue>:<shard>}:payload
redq:{<queue>:<shard>}:stream
redq:{<queue>:<shard>}:dlq
redq:{<queue>:<shard>}:lease
redq:{<queue>:<shard>}:meta
```

Example:

```text
redq:{email:3}:delay
redq:{email:3}:payload
redq:{email:3}:stream
redq:{email:3}:dlq
redq:{email:3}:lease
```

The hash tag keeps Lua scripts and multi-key operations inside one Redis Cluster slot.

## Operational Notes

- Run at least one scheduler for every active queue.
- Use unique `ConsumerName` values per live consumer instance. Leaving it empty lets redq generate one.
- Keep `PendingMinIdle` greater than the normal maximum handler duration.
- Keep handlers reentrant and idempotent.
- Do not change a queue's shard count casually after production traffic starts.
- `PayloadCleanupOnSuccess` is the default and prevents payload hashes from growing forever.
- `StreamRetentionDeleteOnAck` is the default and prevents Redis Streams from growing forever.
- Use `PayloadCleanupNever` or `StreamRetentionKeep` only when you have a separate retention plan.
- Missing payloads become DLQ tombstones by default. They are queryable but cannot be replayed.

## Project Layout

```text
.
├── *.go                  Public redq package API
├── internal/lua          Redis Lua scripts
├── internal/rediskey     Redis key builder and Cluster slot helpers
├── internal/shard        Deterministic shard selection
├── internal/util         Internal utilities
├── cmd/examples          Runnable examples
├── tests/integration     Real Redis integration tests
└── docs                  Architecture notes and verification records
```

## Development

Run all tests:

```bash
go test ./...
```

Run race-sensitive package tests:

```bash
go test -race . ./internal/rediskey ./internal/shard -count=1
```

Run real Redis integration tests:

```bash
DELAYQUEUE_REDIS_ADDR=localhost:6379 DELAYQUEUE_REDIS_PASSWORD=123456 go test ./tests/integration -count=1 -v
```

Run benchmarks:

```bash
go test -run '^$' -bench=. ./internal/rediskey ./internal/shard .
```

## Documentation

- [Architecture](docs/architecture.md)
- [Redis Cluster notes](docs/redis-cluster.md)
- [Testing and verification](docs/testing-verification.md)

## License

MIT. See [LICENSE](LICENSE).
