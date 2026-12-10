package websocket

import (
	"context"
	"fmt"
	"io"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Source struct {
	conn    *ws.Conn
	pending []event.Event
}

func New(
	ctx context.Context,
	options Options,
) (*Source, error) {
	if err := options.Validate(); err != nil {
		return nil, err
	}

	conn, _, err := ws.Dial(
		ctx,
		options.URL,
		&ws.DialOptions{
			HTTPHeader: options.Headers.Clone(),
			HTTPClient: transport.NewHTTPClient(
				options.TLSConfig,
			),
		},
	)
	if err != nil {
		return nil, fmt.Errorf(
			"dial websocket: %w",
			err,
		)
	}

	conn.SetReadLimit(options.MaxMessageSize)

	pending, err := transport.Initialize(
		ctx,
		conn,
		options.Initialization,
	)

	if err != nil {
		_ = conn.CloseNow()
		return nil, fmt.Errorf(
			"initialize websocket connection: %w",
			err,
		)
	}

	return &Source{
		conn:    conn,
		pending: pending,
	}, nil
}

func (s *Source) Next(
	ctx context.Context,
) (event.Event, error) {
	if err := ctx.Err(); err != nil {
		return event.Event{}, err
	}

	if len(s.pending) > 0 {
		ev := s.pending[0]

		s.pending[0] = event.Event{}
		s.pending = s.pending[1:]

		if len(s.pending) == 0 {
			s.pending = nil
		}

		return ev, nil
	}

	messageType, payload, err := s.conn.Read(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return event.Event{}, ctx.Err()
		}

		if ws.CloseStatus(err) == ws.StatusNormalClosure {
			return event.Event{}, io.EOF
		}

		return event.Event{}, fmt.Errorf(
			"read websocket message: %w",
			err,
		)
	}

	return transport.ToEvent(messageType, payload)
}

func (s *Source) Close() error {
	return s.conn.Close(
		ws.StatusNormalClosure,
		"",
	)
}
