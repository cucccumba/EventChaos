package session

import (
	"context"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type directionSink struct {
	conn         *ws.Conn
	writeTimeout time.Duration
	budget       *EventBudget
}

var _ engine.Sink = (*directionSink)(nil)

func newDirectionSink(
	conn *ws.Conn,
	writeTimeout time.Duration,
	budget *EventBudget,
) *directionSink {
	return &directionSink{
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
			return ctx.Err()
		}

		if writeCtx.Err() != nil {
			err = writeCtx.Err()
		}

		s.budget.ReleasePublication(err)

		return &OperationError{
			Operation: OperationWrite,
			Err:       err,
		}
	}

	s.budget.CommitPublication()

	return nil
}
