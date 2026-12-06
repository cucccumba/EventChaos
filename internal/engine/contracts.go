package engine

import (
	"context"

	"github.com/cucccumba/eventchaos/internal/event"
)

type Source interface {
	Next(ctx context.Context) (event.Event, error)
}

type Transformer interface {
	Name() string

	Apply(
		ctx context.Context,
		e event.Event,
	) ([]event.Event, error)

	Flush(
		ctx context.Context,
	) ([]event.Event, error)
}

type Sink interface {
	Publish(
		ctx context.Context,
		e event.Event,
	) error
}
