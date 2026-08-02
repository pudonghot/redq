package redq

import "time"

const DefaultRetryInterval = time.Second

// RetryPolicy 计算第 attempt 次失败后的下一次重试延迟。
type RetryPolicy interface {
	NextDelay(attempt int) time.Duration
}

// FixedRetryPolicy 表示固定间隔重试策略。
type FixedRetryPolicy struct {
	Interval time.Duration
}

func (p FixedRetryPolicy) NextDelay(int) time.Duration {
	if p.Interval <= 0 {
		return DefaultRetryInterval
	}
	return p.Interval
}

// ExponentialRetryPolicy 表示指数退避重试策略。
type ExponentialRetryPolicy struct {
	Initial    time.Duration
	Max        time.Duration
	Multiplier float64
}

func (p ExponentialRetryPolicy) NextDelay(attempt int) time.Duration {
	initial := p.Initial
	if initial <= 0 {
		initial = DefaultRetryInterval
	}
	multiplier := p.Multiplier
	if multiplier < 1 {
		multiplier = 2
	}
	delay := initial
	for i := 1; i < attempt; i++ {
		delay = time.Duration(float64(delay) * multiplier)
		if p.Max > 0 && delay > p.Max {
			return p.Max
		}
	}
	if p.Max > 0 && delay > p.Max {
		return p.Max
	}
	return delay
}
