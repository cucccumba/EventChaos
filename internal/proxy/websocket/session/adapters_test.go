package session

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type stubReader struct {
	err error
}

func (r stubReader) Next(
	ctx context.Context,
) (event.Event, error) {
	return event.Event{}, r.err
}

func TestDirectionSourceNormalCloseReturnsEOF(t *testing.T) {
	closeErr := ws.CloseError{Code: ws.StatusNormalClosure, Reason: "finished"}
	source := newDirectionSource(stubReader{err: closeErr}, NewEventBudget(0, 0))
	if _, err := source.Next(t.Context()); err != io.EOF {
		t.Fatalf("Next() error = %v, want EOF", err)
	}
	if !errors.Is(source.normalClose, closeErr) {
		t.Fatalf("normal close = %v, want %v", source.normalClose, closeErr)
	}
}

func TestDirectionSourcePreservesEOF(t *testing.T) {
	source := newDirectionSource(
		stubReader{
			err: io.EOF,
		},
		NewEventBudget(0, 0),
	)

	_, err := source.Next(t.Context())

	if err == io.EOF {
		t.Fatal("EOF must not terminate Engine normally")
	}

	if !errors.Is(err, io.EOF) {
		t.Fatalf(
			"expected wrapped EOF, got %v",
			err,
		)
	}
}

func TestDirectionSourceCancellation(t *testing.T) {
	reader := transport.NewReader(
		transport.ReadBufferLimits{MaxEvents: 1, MaxBytes: 1024},
	)

	source := newDirectionSource(reader, NewEventBudget(0, 0))

	ctx, cancel := context.WithCancel(
		t.Context(),
	)

	cancel()

	_, err := source.Next(ctx)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf(
			"expected context cancellation, got %v",
			err,
		)
	}
}

func TestDirectionSinkRequiresMessageType(
	t *testing.T,
) {
	sink := newDirectionSink(
		DownstreamToUpstream,
		nil,
		time.Second,
		NewEventBudget(0, 0),
	)

	ev := event.Event{
		Payload: []byte("hello"),
	}

	err := sink.Publish(
		t.Context(),
		ev,
	)

	if err == nil {
		t.Fatal("expected missing message type error")
	}
}

func TestDirectionSinkCancellation(t *testing.T) {
	sink := newDirectionSink(
		DownstreamToUpstream,
		nil,
		time.Second,
		NewEventBudget(0, 0),
	)

	ctx, cancel := context.WithCancel(
		t.Context(),
	)

	cancel()

	err := sink.Publish(
		ctx,
		event.Event{},
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf(
			"expected context cancellation, got %v",
			err,
		)
	}
}

func TestDirectionSourceReadDoesNotConsumeBudget(t *testing.T) {
	budget := NewEventBudget(1, 0)
	source := newDirectionSource(stubReader{}, budget)

	for range 2 {
		if _, err := source.Next(t.Context()); err != nil {
			t.Fatalf("read before admission failed: %v", err)
		}
	}
	if !budget.TryAdmit() {
		t.Fatal("reads consumed the only input slot")
	}
}

func TestDirectionSourceAdmissionConsumesBudget(t *testing.T) {
	source := newDirectionSource(stubReader{}, NewEventBudget(1, 0))

	if !source.TryAdmit() {
		t.Fatal("expected the first admission to succeed")
	}
	if source.TryAdmit() {
		t.Fatal("expected the exhausted budget to reject admission")
	}
	if _, err := source.Next(t.Context()); err != io.EOF {
		t.Fatalf("expected EOF after admission exhausted the budget, got %v", err)
	}
}

func newInterruptibleTestSource(budget *EventBudget) *directionSource {
	reader := transport.NewReader(transport.ReadBufferLimits{MaxEvents: 1, MaxBytes: 1024})
	return newDirectionSource(reader, budget)
}

func TestDirectionSourceSupportsInterruptibleRead(t *testing.T) {
	source := newInterruptibleTestSource(NewEventBudget(0, 0))
	if !source.SupportsInterruptibleRead() {
		t.Fatal("expected the WebSocket reader to support interruptible reads")
	}
}

func TestDirectionSourceDoesNotSupportInterruptibleRead(t *testing.T) {
	source := newDirectionSource(stubReader{}, NewEventBudget(0, 0))
	if source.SupportsInterruptibleRead() {
		t.Fatal("expected a reader with only Next to report no interruptible read support")
	}
}

func startBlockedRead(ctx context.Context, source *directionSource) <-chan error {
	result := make(chan error, 1)
	go func() {
		_, err := source.Next(ctx)
		result <- err
	}()
	synctest.Wait()
	return result
}

func TestDirectionSourceInterruptedByContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := newInterruptibleTestSource(NewEventBudget(0, 0))
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		result := startBlockedRead(ctx, source)
		cause := errors.New("session stopped")
		cancel(cause)
		if err := <-result; err != cause {
			t.Fatalf("expected cancellation cause %v, got %v", cause, err)
		}
	})
}

func TestDirectionSourceInterruptedByInputLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := newInterruptibleTestSource(NewEventBudget(1, 0))
		result := startBlockedRead(t.Context(), source)
		if !source.TryAdmit() {
			t.Fatal("expected the final input slot to be available")
		}
		if err := <-result; err != io.EOF {
			t.Fatalf("expected EOF from the interrupted read, got %v", err)
		}
	})
}
