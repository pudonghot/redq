package redq

import (
	"encoding/json"
	"time"
)

type taskEnvelope struct {
	ID             string            `json:"id"`
	Queue          string            `json:"queue"`
	Shard          int               `json:"shard"`
	Payload        []byte            `json:"payload"`
	RunAtUnixMilli int64             `json:"run_at_unix_milli"`
	MaxAttempts    int               `json:"max_attempts"`
	Attempt        int               `json:"attempt"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	LastError      string            `json:"last_error,omitempty"`
	CreatedAt      int64             `json:"created_at_unix_milli"`
}

func encodeTaskEnvelope(task Task, shard int, now time.Time) ([]byte, error) {
	envelope := taskEnvelope{
		ID:             task.ID,
		Queue:          task.Queue,
		Shard:          shard,
		Payload:        task.Payload,
		RunAtUnixMilli: task.RunAt.UnixMilli(),
		MaxAttempts:    task.EffectiveMaxAttempts(),
		Attempt:        task.Attempt,
		IdempotencyKey: task.IdempotencyKey,
		Metadata:       task.Metadata,
		LastError:      task.LastError,
		CreatedAt:      now.UnixMilli(),
	}
	return json.Marshal(envelope)
}

func decodeTaskEnvelope(data []byte) (Task, error) {
	var envelope taskEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return Task{}, err
	}
	return Task{
		ID:             envelope.ID,
		Queue:          envelope.Queue,
		Payload:        envelope.Payload,
		RunAt:          time.UnixMilli(envelope.RunAtUnixMilli),
		MaxAttempts:    envelope.MaxAttempts,
		Attempt:        envelope.Attempt,
		IdempotencyKey: envelope.IdempotencyKey,
		Metadata:       envelope.Metadata,
		LastError:      envelope.LastError,
	}, nil
}
