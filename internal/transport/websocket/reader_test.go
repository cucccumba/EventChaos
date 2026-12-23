package websocket

import (
	"bytes"
	"context"
	"errors"
	"testing"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
)

func TestReaderPreservesMessageTypes(t *testing.T) {
	ctx, client, peer := wsutil.NewPair(t)

	reader := NewReader(ReadBufferLimits{MaxEvents: 4, MaxBytes: 1024})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		reader.Run(client)
	}()
	defer func() {
		client.CloseNow()
		<-readerDone
	}()

	for _, message := range []struct {
		kind ws.MessageType
		data []byte
	}{
		{ws.MessageText, []byte("hello")},
		{ws.MessageBinary, []byte{0, 1, 255}},
	} {
		if err := peer.Write(ctx, message.kind, message.data); err != nil {
			t.Fatal(err)
		}
		ev, err := reader.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(ev.Payload, message.data) {
			t.Fatalf("payload: got %v, want %v", ev.Payload, message.data)
		}
		if string(ev.Headers[MessageTypeHeader]) != map[ws.MessageType]string{
			ws.MessageText:   "text",
			ws.MessageBinary: "binary",
		}[message.kind] {
			t.Fatalf("incorrect message type header: %q", ev.Headers[MessageTypeHeader])
		}
	}
}

func TestReaderNextCancellation(t *testing.T) {
	reader := NewReader(ReadBufferLimits{MaxEvents: 1, MaxBytes: 1})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := reader.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Next error = %v, want cancellation", err)
	}
}

func TestReaderOverflowDrainsBufferedMessages(t *testing.T) {
	ctx, client, peer := wsutil.NewPair(t)

	reader := NewReader(ReadBufferLimits{MaxEvents: 1, MaxBytes: 10})
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- reader.Run(client)
	}()
	defer func() {
		client.CloseNow()
		<-done
	}()

	if err := peer.Write(ctx, ws.MessageBinary, []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := peer.Write(ctx, ws.MessageBinary, []byte("second")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrReadQueueFull) {
			t.Fatalf(
				"Run error = %v, want queue full",
				err,
			)
		}

	case <-ctx.Done():
		t.Fatal("reader did not terminate")
	}
	ev, err := reader.Next(ctx)
	if err != nil || string(ev.Payload) != "first" {
		t.Fatalf("buffered event = %q, error = %v", ev.Payload, err)
	}
	if _, err := reader.Next(ctx); !errors.Is(err, ErrReadQueueFull) {
		t.Fatalf("Next error = %v, want queue full", err)
	}
}

func TestReaderLimitsAndReuse(t *testing.T) {
	defaults := NewReader(ReadBufferLimits{})
	if !defaults.SupportsInterruptibleRead() || defaults.limits != (ReadBufferLimits{MaxEvents: DefaultReadBufferEvents, MaxBytes: DefaultReadBufferBytes}) {
		t.Fatalf("unexpected reader defaults: %+v", defaults.limits)
	}
	for _, tc := range []struct {
		name   string
		limits ReadBufferLimits
	}{
		{"events", ReadBufferLimits{MaxEvents: 1, MaxBytes: 10}},
		{"bytes", ReadBufferLimits{MaxEvents: 2, MaxBytes: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReader(tc.limits)
			ctx, cancel := context.WithCancelCause(t.Context())
			cause := errors.New("interrupt")
			cancel(cause)
			if _, err := r.Next(ctx); !errors.Is(err, cause) {
				t.Fatalf("Next error = %v", err)
			}
			for _, s := range []string{"abc", "def"} {
				if !r.enqueue(event.Event{Payload: []byte(s)}) || r.enqueue(event.Event{Payload: []byte("x")}) {
					t.Fatal("incorrect queue limit")
				}
				ev, err := r.Next(t.Context())
				if err != nil || string(ev.Payload) != s || r.bytes != 0 {
					t.Fatalf("Next = %q, %v, remaining bytes = %d", ev.Payload, err, r.bytes)
				}
			}
		})
	}
}

func TestReaderDiscardIncomingAfter(t *testing.T) {
	r := NewReader(ReadBufferLimits{MaxEvents: 2, MaxBytes: 3})
	done := make(chan struct{})
	r.DiscardIncomingAfter(done)
	for _, s := range []string{"a", "bc"} {
		if !r.enqueue(event.Event{Payload: []byte(s)}) {
			t.Fatal("queue filled too early")
		}
	}
	close(done)
	for _, s := range []string{"defg", "hi"} {
		if !r.enqueue(event.Event{Payload: []byte(s)}) {
			t.Fatal("discard triggered overflow")
		}
	}
	if len(r.events) != 2 || r.bytes != 3 {
		t.Fatalf("queue changed after discard: %d events, %d bytes", len(r.events), r.bytes)
	}
	ev, err := r.Next(t.Context())
	if err != nil || string(ev.Payload) != "a" {
		t.Fatalf("buffered event = %q, %v", ev.Payload, err)
	}
	if got := r.DiscardBuffered(); got != (BufferStats{Events: 3, Bytes: 8}) {
		t.Fatalf("discarded %+v, want 3 events and 8 bytes", got)
	}
	if got := r.DiscardBuffered(); got != (BufferStats{}) {
		t.Fatalf("counted twice: %+v", got)
	}
}

func TestReaderDiscardBuffered(t *testing.T) {
	reader := NewReader(
		ReadBufferLimits{
			MaxEvents: 4,
			MaxBytes:  1024,
		},
	)

	for _, payload := range []string{
		"first",
		"second",
		"third",
	} {
		if !reader.enqueue(event.Event{
			Payload: []byte(payload),
		}) {
			t.Fatal("enqueue failed")
		}
	}

	stats := reader.DiscardBuffered()

	if stats.Events != 3 {
		t.Errorf(
			"discarded events = %d, want 3",
			stats.Events,
		)
	}

	if stats.Bytes != 16 {
		t.Errorf(
			"discarded bytes = %d, want 16",
			stats.Bytes,
		)
	}

	if len(reader.events) != 0 {
		t.Fatal("reader queue is not empty")
	}

	if reader.bytes != 0 {
		t.Fatal("reader byte counter is not zero")
	}

	second := reader.DiscardBuffered()

	if second != (BufferStats{}) {
		t.Fatalf(
			"unexpected second discard: %+v",
			second,
		)
	}
}
