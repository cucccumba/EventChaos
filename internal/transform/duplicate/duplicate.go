package duplicate

import (
	"context"
	"fmt"
	"math"
	"math/rand"

	"github.com/cucccumba/eventchaos/internal/event"
)

type Transformer struct {
	probability float64
	rng         *rand.Rand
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if t.rng.Float64() < t.probability {
		return []event.Event{e, e.Clone()}, nil
	}

	return []event.Event{e}, nil
}

func (t *Transformer) Flush(
	ctx context.Context,
) ([]event.Event, error) {
	return nil, ctx.Err()
}
