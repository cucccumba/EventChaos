package reorder

import (
	"context"
	"fmt"
	"math/rand"

	"github.com/cucccumba/eventchaos/internal/event"
)

type Transformer struct {
	window int
	buffer []event.Event
	rng    *rand.Rand
}

func New(window int, seed int64) (*Transformer, error) {
	if window < 2 {
		return nil, fmt.Errorf(
			"reorder window must be at least 2",
		)
	}

	return &Transformer{
		window: window,
		buffer: make([]event.Event, 0, window),
		rng:    rand.New(rand.NewSource(seed)),
	}, nil
}

func (t *Transformer) Name() string {
	return "reorder"
}

func (t *Transformer) Apply(
	ctx context.Context,
	e event.Event,
) ([]event.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return t.drain(), nil
}

func (t *Transformer) drain() []event.Event {
	if len(t.buffer) == 0 {
		return nil
	}

	t.rng.Shuffle(len(t.buffer), func(i, j int) {
		t.buffer[i], t.buffer[j] =
			t.buffer[j], t.buffer[i]
	})

	events := t.buffer
	t.buffer = nil

	return events
}
