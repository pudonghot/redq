package redq

import (
	"testing"
	"time"
)

// 验证任务最大尝试次数的默认值逻辑；期望未设置时使用 DefaultMaxAttempts，显式设置时使用业务值。
func TestTaskEffectiveMaxAttempts(t *testing.T) {
	task := Task{}
	if got, want := task.EffectiveMaxAttempts(), DefaultMaxAttempts; got != want {
		t.Fatalf("effective max attempts = %d, want %d", got, want)
	}

	task.MaxAttempts = 9
	if got, want := task.EffectiveMaxAttempts(), 9; got != want {
		t.Fatalf("effective max attempts = %d, want %d", got, want)
	}
}

// 验证合法任务可以通过校验；期望 queue、payload、runAt 都正常时不返回错误。
func TestTaskValidate(t *testing.T) {
	task := Task{
		Queue:   "email",
		Payload: []byte(`{"hello":"world"}`),
		RunAt:   time.Now().Add(time.Minute),
	}

	if err := task.Validate(); err != nil {
		t.Fatalf("task should be valid: %v", err)
	}
}

// 验证空 payload 会被拒绝；期望框架不允许写入无业务内容的任务。
func TestTaskValidateRejectsEmptyPayload(t *testing.T) {
	task := Task{
		Queue: "email",
		RunAt: time.Now().Add(time.Minute),
	}

	if err := task.Validate(); err == nil {
		t.Fatal("expected empty payload error")
	}
}
