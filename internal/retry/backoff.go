package retry

import (
	"context"
	"math/rand/v2"
	"time"
)

type Backoff struct {
	initial time.Duration
	maximum time.Duration
	current time.Duration
	jitter  float64
}

func NewBackoff(
	initial time.Duration,
	maximum time.Duration,
	jitter float64,
) *Backoff {
	return &Backoff{
		initial: initial,
		maximum: maximum,
		current: initial,
		jitter:  jitter,
	}
}

func (b *Backoff) Next() time.Duration {
	delay := b.current

	if b.current > b.maximum/2 {
		b.current = b.maximum
	} else {
		b.current *= 2
	}

	if b.jitter == 0 {
		return delay
	}

	factor := 1 - b.jitter*rand.Float64()

	return time.Duration(float64(delay) * factor)
}

func (b *Backoff) Reset() {
	b.current = b.initial
}

func Wait(
	ctx context.Context,
	delay time.Duration,
) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
