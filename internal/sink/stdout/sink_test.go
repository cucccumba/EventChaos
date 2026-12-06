package stdout

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/cucccumba/eventchaos/internal/event"
)

func TestPublishWritesPayloadAndNewline(t *testing.T) {
	var output bytes.Buffer
	sink := New(&output)
	for _, payload := range []string{"first", "", "third"} {
		if err := sink.Publish(context.Background(), event.Event{Payload: []byte(payload)}); err != nil {
			t.Fatalf("Publish(%q) returned %v", payload, err)
		}
	}
	if got, want := output.String(), "first\n\nthird\n"; got != want {
		t.Errorf("output = %q, want %q", got, want)
	}
}

func TestPublishCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var output bytes.Buffer
	err := New(&output).Publish(ctx, event.Event{Payload: []byte("discard")})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Publish returned %v, want context.Canceled", err)
	}
	if output.Len() != 0 {
		t.Errorf("unexpected output after cancellation: %q", output.Bytes())
	}
}

type failingWriter struct {
	err error
}

func (w failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestPublishReturnsWriterError(t *testing.T) {
	want := errors.New("write failed")
	err := New(failingWriter{err: want}).Publish(context.Background(), event.Event{})
	if !errors.Is(err, want) {
		t.Errorf("Publish returned %v, want %v", err, want)
	}
}
