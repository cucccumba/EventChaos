package session

import (
	"context"
	"errors"
	"net"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type directionSink struct {
	direction    Direction
	conn         *ws.Conn
	writeTimeout time.Duration
	budget       *EventBudget
}

var _ engine.Sink = (*directionSink)(nil)

func newDirectionSink(
	direction Direction,
	conn *ws.Conn,
	writeTimeout time.Duration,
	budget *EventBudget,
) *directionSink {
	return &directionSink{
		direction:    direction,
		conn:         conn,
		writeTimeout: writeTimeout,
		budget:       budget,
	}
}

func (s *directionSink) Publish(
	ctx context.Context,
	ev event.Event,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	messageType, payload, err := transport.FromEvent(
		ev,
		0,
	)
	if err != nil {
		return &OperationError{
			Operation: OperationConvert,
			Err:       err,
		}
	}

	if err := s.budget.ReservePublication(ctx); err != nil {
		return err
	}

	writeCtx, cancel := context.WithTimeout(
		ctx,
		s.writeTimeout,
	)
	defer cancel()

	if err := s.conn.Write(
		writeCtx,
		messageType,
		payload,
	); err != nil {
		if ctx.Err() != nil {
			s.budget.ReleasePublication(nil)
			return context.Cause(ctx)
		}
		if writeCtx.Err() != nil {
			err = writeCtx.Err()
		}

		writeErr := &OperationError{Operation: OperationWrite, Err: err}
		var cause error
		if !errors.Is(err, net.ErrClosed) {
			cause = &DirectionError{Direction: s.direction, Err: writeErr}
		}
		s.budget.ReleasePublication(cause)
		return writeErr
	}

	s.budget.CommitPublication()

	return nil
}
