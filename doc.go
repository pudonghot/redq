// Package redq provides a Redis-backed delay queue for Go services.
//
// It stores delayed tasks in Redis ZSets, schedules due tasks into Redis
// Streams, consumes them through Consumer Groups, and includes retry, DLQ,
// pending recovery, and Redis Cluster-safe key semantics.
package redq
