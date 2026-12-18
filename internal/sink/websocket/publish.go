package websocket

import (
	"context"
	"errors"
	"fmt"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

var _ engine.Sink = (*Sink)(nil)

func (s *Sink) Publish(
	ctx context.Context,
	ev event.Event,
) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	conn, err := s.activeConnection()
	if err != nil {
		return err
	}

	messageType, payload, err := transport.FromEvent(
		ev,
		s.options.DefaultMessageType,
	)
	if err != nil {
		return fmt.Errorf(
			"convert event to websocket message: %w",
			err,
		)
	}

	if s.options.WriteTimeout > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(
			ctx,
			s.options.WriteTimeout,
		)

		defer cancel()
	}

	if err := conn.Write(
		ctx,
		messageType,
		payload,
	); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
			err = context.Cause(ctx)
		}
		s.setClientError(err)

		_ = conn.CloseNow()

		return fmt.Errorf(
			"publish websocket message: %w",
			err,
		)
	}

	return nil
}
