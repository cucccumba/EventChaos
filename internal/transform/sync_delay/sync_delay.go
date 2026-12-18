package sync_delay

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
)

type Transformer struct {
	probability   float64
	minDelay      time.Duration
	maxDelay      time.Duration
	rng           *rand.Rand
	delayedEvents uint64
}

func New(
	probability float64,
	minDelay time.Duration,
	maxDelay time.Duration,
	seed int64,
) (*Transformer, error) {
	if math.IsNaN(probability) ||
		probability < 0 || probability > 1 {
		return nil, fmt.Errorf("invalid probability")
	}

	if minDelay < 0 {
		return nil, fmt.Errorf(
			"minimum delay must not be negative",
		)
	}

	if maxDelay < minDelay {
		return nil, fmt.Errorf(
			"maximum delay must not be less than minimum delay",
		)
	}

	return &Transformer{
		probability: probability,
		minDelay:    minDelay,
		maxDelay:    maxDelay,
		rng:         rand.New(rand.NewSource(seed)),
	}, nil
}

func (t *Transformer) Name() string {
	return "sync-delay"
}

func (t *Transformer) Apply(
	ctx context.Context,
	e event.Event,
) ([]event.Event, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}

	if t.rng.Float64() >= t.probability {
		return []event.Event{e}, nil
	}

	duration := t.nextDelay()

	if duration == 0 {
		return []event.Event{e}, nil
	}

	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return nil, context.Cause(ctx)

	case <-timer.C:
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}

		t.delayedEvents++

		return []event.Event{e}, nil
	}
}

func (t *Transformer) Flush(
	ctx context.Context,
) ([]event.Event, error) {
	return nil, context.Cause(ctx)
}

func (t *Transformer) Metrics() metrics.TransformerMetrics {
	return metrics.TransformerMetrics{
		DelayedEvents: t.delayedEvents,
	}
}

func (t *Transformer) nextDelay() time.Duration {
	if t.minDelay == t.maxDelay {
		return t.minDelay
	}

	delta := int64(t.maxDelay - t.minDelay)

	return t.minDelay +
		time.Duration(t.rng.Int63n(delta))
}
