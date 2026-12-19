package duplicate

import (
	"context"
	"fmt"
	"math"
	"math/rand"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
)

type Transformer struct {
	probability float64
	rng         *rand.Rand
	addedEvents uint64
}

func (t *Transformer) Name() string {
	return "duplicate"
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
		t.addedEvents++

		return []event.Event{e, e.Clone()}, nil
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
		AddedEvents: t.addedEvents,
	}
}
