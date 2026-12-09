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
	conn *ws.Conn
}

func New(
	ctx context.Context,
	url string,
	maxMessageSize int64,
) (*Source, error) {
	if maxMessageSize <= 0 {
		return nil, fmt.Errorf(
			"maximum message size must be positive",
		)
	}

	conn, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		return nil, fmt.Errorf(
			"dial websocket: %w",
			err,
		)
	}

	conn.SetReadLimit(maxMessageSize)

	return &Source{
		conn: conn,
	}, nil
}

func (s *Source) Next(
	ctx context.Context,
) (event.Event, error) {
	if err := ctx.Err(); err != nil {
		return event.Event{}, err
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
