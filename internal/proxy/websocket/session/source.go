package session

import (
	"context"
	"errors"
	"io"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type directionSource struct {
	reader      engine.Source
	budget      *EventBudget
	discarded   transport.BufferStats
	normalClose error
}

var _ engine.Source = (*directionSource)(nil)
var _ engine.AdmissionSource = (*directionSource)(nil)
var _ engine.InterruptibleSource = (*directionSource)(nil)

func (s *directionSource) SupportsInterruptibleRead() bool {
	reader, ok := s.reader.(engine.InterruptibleSource)
	return ok && reader.SupportsInterruptibleRead()
}

func newDirectionSource(
	reader engine.Source,
	budget *EventBudget,
) *directionSource {
	return &directionSource{
		reader: reader,
		budget: budget,
	}
}

func (s *directionSource) TryAdmit() bool {
	return s.budget.TryAdmit()
}

func (s *directionSource) Next(
	ctx context.Context,
) (event.Event, error) {
	if ctx.Err() != nil {
		return event.Event{}, context.Cause(ctx)
	}

	if s.budget.inputCtx.Err() != nil {
		return event.Event{}, io.EOF
	}

	readCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	stop := context.AfterFunc(s.budget.inputCtx, func() {
		cancel(errInputLimit)
	})
	defer stop()

	ev, err := s.reader.Next(readCtx)
	if err != nil {
		if errors.Is(err, errInputLimit) {
			return event.Event{}, io.EOF
		}

		if ctx.Err() != nil &&
			errors.Is(err, context.Cause(ctx)) {
			return event.Event{}, err
		}

		if ws.CloseStatus(err) == ws.StatusNormalClosure {
			s.normalClose = err
			return event.Event{}, io.EOF
		}

		return event.Event{}, &OperationError{
			Operation: OperationRead,
			Err:       err,
		}
	}

	if ctx.Err() != nil {
		s.discarded.Events++
		s.discarded.Bytes += int64(len(ev.Payload))

		return event.Event{}, context.Cause(ctx)
	}

	return ev, nil
}
