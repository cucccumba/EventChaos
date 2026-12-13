package websocket

import (
	"context"
	"errors"
	"sync"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
)

// ErrReadQueueFull indicates that the reader cannot buffer another message.
var ErrReadQueueFull = errors.New("websocket source read queue is full")

// Reader buffers application messages while keeping the WebSocket read loop
// active for ping/pong handling. One Run and one Next caller per Reader.
type Reader struct {
	limits ReadBufferLimits
	ready  chan struct{}

	mu     sync.Mutex
	events []event.Event
	bytes  int64
	err    error
	done   bool
}

// NewReader creates a reader with validated, finite queue limits.
// The caller owns the connection and must close it to stop Run.
func NewReader(limits ReadBufferLimits) *Reader {
	if limits == (ReadBufferLimits{}) {
		limits = ReadBufferLimits{
			MaxEvents: DefaultReadBufferEvents,
			MaxBytes:  DefaultReadBufferBytes,
		}
	}
	return &Reader{
		limits: limits,
		ready:  make(chan struct{}, 1),
	}
}

// Run consumes one connection until read failure or queue overflow.
// The connection is closed only when its bounded queue overflows.
func (r *Reader) Run(conn *ws.Conn) {
	err := r.readMessages(conn)
	r.mu.Lock()
	r.err = err
	r.done = true
	close(r.ready)
	r.mu.Unlock()
}

func (r *Reader) readMessages(conn *ws.Conn) error {
	for {
		kind, payload, err := conn.Read(context.Background())
		if err != nil {
			return err
		}
		ev, err := ToEvent(kind, payload)
		if err != nil {
			return err
		}
		if !r.enqueue(ev) {
			_ = conn.CloseNow()
			return ErrReadQueueFull
		}
	}
}

func (r *Reader) enqueue(ev event.Event) bool {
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

// Next drains already buffered events before returning the terminal read error.
// Cancellation interrupts waiting; it does not close the underlying connection.
func (r *Reader) Next(ctx context.Context) (event.Event, error) {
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
		done := r.done
		r.mu.Unlock()
		if done {
			return event.Event{}, err
		}
		select {
		case <-ctx.Done():
			return event.Event{}, ctx.Err()
		case <-r.ready:
		}
	}
}
