package websocket

import (
	"context"
	"errors"
	"fmt"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
)

type InitializationStep struct {
	Message         InitialMessage
	SuccessMatcher  ResponseMatcher
	RejectMatcher   ResponseMatcher
	ResponseTimeout time.Duration
}

func (s InitializationStep) Validate() error {
	if err := s.Message.Validate(); err != nil {
		return err
	}

	if s.SuccessMatcher == nil {
		if s.RejectMatcher != nil {
			return fmt.Errorf("reject matcher requires a success matcher")
		}
		return nil
	}

	if s.ResponseTimeout <= 0 {
		return fmt.Errorf("response timeout must be positive")
	}

	if err := s.SuccessMatcher.Validate(); err != nil {
		return err
	}

	if s.RejectMatcher != nil {
		return s.RejectMatcher.Validate()
	}

	return nil
}

type InitializationOptions struct {
	Steps            []InitializationStep
	MaxPendingEvents int
	MaxPendingBytes  int64
}

func (o InitializationOptions) Validate() error {
	for i, step := range o.Steps {
		if err := step.Validate(); err != nil {
			return fmt.Errorf(
				"initialization step %d: %w",
				i, err,
			)
		}

		if step.SuccessMatcher != nil {
			if o.MaxPendingEvents <= 0 {
				return fmt.Errorf(
					"maximum pending events must be positive",
				)
			}

			if o.MaxPendingBytes <= 0 {
				return fmt.Errorf(
					"maximum pending bytes must be positive",
				)
			}
		}
	}

	return nil
}

type pendingBuffer struct {
	events    []event.Event
	bytes     int64
	maxEvents int
	maxBytes  int64
}

func (b *pendingBuffer) Add(
	messageType ws.MessageType,
	payload []byte,
) error {
	if len(b.events) >= b.maxEvents {
		return ErrPendingEventsLimit
	}

	size := int64(len(payload))

	if size > b.maxBytes-b.bytes {
		return ErrPendingBytesLimit
	}

	ev, err := ToEvent(messageType, payload)
	if err != nil {
		return err
	}

	b.events = append(b.events, ev)
	b.bytes += size

	return nil
}

func Initialize(
	ctx context.Context,
	conn *ws.Conn,
	options InitializationOptions,
) ([]event.Event, error) {
	if err := options.Validate(); err != nil {
		return nil, err
	}

	buffer := pendingBuffer{
		maxEvents: options.MaxPendingEvents,
		maxBytes:  options.MaxPendingBytes,
	}

	for i, step := range options.Steps {
		if err := conn.Write(
			ctx,
			step.Message.Type,
			step.Message.Payload,
		); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
				err = context.Cause(ctx)
			}
			return nil, fmt.Errorf(
				"initialization step %d: send message: %w",
				i, err,
			)
		}

		if step.SuccessMatcher == nil {
			continue
		}

		responseCtx, cancel := context.WithTimeout(
			ctx,
			step.ResponseTimeout,
		)

		err := awaitResponse(
			responseCtx,
			conn,
			step.SuccessMatcher,
			step.RejectMatcher,
			&buffer,
		)

		cancel()

		if err != nil {
			return nil, fmt.Errorf(
				"initialization step %d: %w",
				i, err,
			)
		}
	}

	return buffer.events, nil
}

func awaitResponse(
	ctx context.Context,
	conn *ws.Conn,
	successMatcher ResponseMatcher,
	rejectMatcher ResponseMatcher,
	buffer *pendingBuffer,
) error {
	for {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		messageType, payload, err := conn.Read(ctx)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
				return context.Cause(ctx)
			}

			return fmt.Errorf("read response: %w", err)
		}

		if rejectMatcher != nil {
			matched, err := rejectMatcher.Match(messageType, payload)
			if err != nil {
				return fmt.Errorf("%w: %w", ErrResponseMatching, err)
			}

			if matched {
				return ErrInitializationRejected
			}
		}

		matched, err := successMatcher.Match(messageType, payload)

		if err != nil {
			return fmt.Errorf(
				"%w: %w",
				ErrResponseMatching,
				err,
			)
		}

		if matched {
			return nil
		}

		if err := buffer.Add(
			messageType,
			payload,
		); err != nil {
			return err
		}
	}
}
