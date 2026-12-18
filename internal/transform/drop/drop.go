package drop

import (
	"context"
	"fmt"
	"math"
	"math/rand"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
)

type Transformer struct {
	probability   float64
	rng           *rand.Rand
	removedEvents uint64
}

func (t *Transformer) Name() string {
	return "drop"
}

func New(
	probability float64,
	seed int64,
) (*Transformer, error) {
	if math.IsNaN(probability) ||
		probability < 0 || probability > 1 {
		return nil, fmt.Errorf("invalid probability")
	}

	return &Transformer{
		probability: probability,
		rng:         rand.New(rand.NewSource(seed)),
	}, nil
}

func (t *Transformer) Apply(
	ctx context.Context,
	e event.Event,
) ([]event.Event, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}

	if t.rng.Float64() < t.probability {
		t.removedEvents++
		return nil, nil
	}

	return []event.Event{e}, nil
}

func (t *Transformer) Flush(
	ctx context.Context,
) ([]event.Event, error) {
	return nil, context.Cause(ctx)
}

func (t *Transformer) Metrics() metrics.TransformerMetrics {
	return metrics.TransformerMetrics{
		RemovedEvents: t.removedEvents,
	}
}
