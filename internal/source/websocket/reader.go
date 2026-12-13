package websocket

import (
	"context"
	"errors"
	"sync"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

var ErrReadQueueFull = errors.New("websocket source read queue is full")

type connectionReader struct {
	limits transport.ReadBufferLimits
	ready  chan struct{}

	mu     sync.Mutex
	events []event.Event
	bytes  int64
	err    error
}

func (r *connectionReader) run(conn *ws.Conn) {
	err := r.readMessages(conn)
	r.mu.Lock()
	r.err = err
	close(r.ready)
	r.mu.Unlock()
}

func (r *connectionReader) readMessages(conn *ws.Conn) error {
	for {
		kind, payload, err := conn.Read(context.Background())
		if err != nil {
			return err
		}
		ev, err := transport.ToEvent(kind, payload)
		if err != nil {
			return err
		}
		if !r.enqueue(ev) {
			_ = conn.CloseNow()
			return ErrReadQueueFull
		}
	}
}

func (r *connectionReader) enqueue(ev event.Event) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	size := int64(len(ev.Payload))
	if len(r.events) >= r.limits.MaxEvents || size > r.limits.MaxBytes-r.bytes {
		return false
	}
	r.events = append(r.events, ev)
	r.bytes += size
	select {
	case r.ready <- struct{}{}:
	default:
	}
	return true
}

func (r *connectionReader) next(ctx context.Context) (event.Event, error) {
	for {
		r.mu.Lock()
		if len(r.events) > 0 {
			ev := r.events[0]
			r.events[0] = event.Event{}
			r.events = r.events[1:]
			if len(r.events) == 0 {
				r.events = nil
			}
			r.bytes -= int64(len(ev.Payload))
			r.mu.Unlock()
			return ev, nil
		}
		err := r.err
		r.mu.Unlock()
		if err != nil {
			return event.Event{}, err
		}
		select {
		case <-ctx.Done():
			return event.Event{}, ctx.Err()
		case <-r.ready:
		}
	}
}
