package websocket

import (
	"context"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
)

type directionSource struct {
	reader engine.Source
}

var _ engine.Source = (*directionSource)(nil)

func newDirectionSource(
	reader engine.Source,
) *directionSource {
	return &directionSource{
		reader: reader,
	}
}

func (s *directionSource) Next(
	ctx context.Context,
) (event.Event, error) {
	if err := ctx.Err(); err != nil {
		return event.Event{}, err
	}

	ev, err := s.reader.Next(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return event.Event{}, ctx.Err()
		}

		return event.Event{}, &OperationError{
			Operation: OperationRead,
			Err:       err,
		}
	}

	return ev, nil
}
