package websocket

import (
	"context"
	"errors"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

const readQueueCapacity = 16

var ErrReadQueueFull = errors.New("websocket source read queue is full")

type connectionReader struct {
	events chan event.Event
	err    error // Published by closing events after the last queued event.
}

func (r *connectionReader) run(conn *ws.Conn) {
	defer close(r.events)
	for {
		kind, payload, err := conn.Read(context.Background())
		if err != nil {
			r.err = err
			return
		}
		ev, err := transport.ToEvent(kind, payload)
		if err != nil {
			r.err = err
			return
		}
		select {
		case r.events <- ev:
		default:
			r.err = ErrReadQueueFull
			_ = conn.CloseNow()
			return
		}
	}
}
