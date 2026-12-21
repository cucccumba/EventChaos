package reorder

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
)

type Transformer struct {
	window          int
	buffer          []event.Event
	positions       []int
	rng             *rand.Rand
	reorderedEvents uint64

	flushTimeout time.Duration
	flushAt      time.Time
	now          func() time.Time
}

func New(window int, seed int64) (*Transformer, error) {
	return NewWithFlushTimeout(window, seed, 0)
}

func NewWithFlushTimeout(
	window int,
	seed int64,
	flushTimeout time.Duration,
) (*Transformer, error) {
	if window < 2 {
		return nil, fmt.Errorf(
			"reorder window must be at least 2",
		)
	}

	if flushTimeout < 0 {
		return nil, fmt.Errorf(
			"flush timeout cannot be negative",
		)
	}

	return &Transformer{
		window:       window,
		positions:    make([]int, window),
		rng:          rand.New(rand.NewSource(seed)),
		flushTimeout: flushTimeout,
		now:          time.Now,
	}, nil
}

func (t *Transformer) Name() string {
	return "reorder"
}

func (t *Transformer) Apply(
	ctx context.Context,
	e event.Event,
) ([]event.Event, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}

	if t.buffer == nil {
		t.buffer = make([]event.Event, 0, t.window)
		if t.flushTimeout > 0 {
			t.flushAt = t.now().Add(t.flushTimeout)
		}
	}

	t.buffer = append(t.buffer, e)

	if len(t.buffer) < t.window {
		return nil, nil
	}

	return t.drain(), nil
}

func (t *Transformer) Flush(
	ctx context.Context,
) ([]event.Event, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}

	return t.drain(), nil
}

func (t *Transformer) NextFlushAt() (time.Time, bool) {
	if len(t.buffer) == 0 || t.flushTimeout == 0 {
		return time.Time{}, false
	}

	return t.flushAt, true
}

func (t *Transformer) FlushDue(
	ctx context.Context,
	now time.Time,
) ([]event.Event, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}

	deadline, ok := t.NextFlushAt()

	if !ok || now.Before(deadline) {
		return nil, nil
	}

	return t.drain(), nil
}

func (t *Transformer) drain() []event.Event {
	if len(t.buffer) == 0 {
		return nil
	}

	positions := t.positions[:len(t.buffer)]

	for i := range positions {
		positions[i] = i
	}

	t.rng.Shuffle(len(t.buffer), func(i, j int) {
		t.buffer[i], t.buffer[j] =
			t.buffer[j], t.buffer[i]

		positions[i], positions[j] =
			positions[j], positions[i]
	})

	for index, originalPosition := range positions {
		if index != originalPosition {
			t.reorderedEvents++
		}
	}

	// The caller may retain this window across subsequent calls.
	events := t.buffer
	t.buffer = nil
	t.flushAt = time.Time{}

	return events
}

func (t *Transformer) Metrics() metrics.TransformerMetrics {
	return metrics.TransformerMetrics{
		BufferedEvents:  uint64(len(t.buffer)),
		ReorderedEvents: t.reorderedEvents,
	}
}
