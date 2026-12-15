package websocket

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type failingReader struct {
	err error
}

func (r failingReader) Next(
	ctx context.Context,
) (event.Event, error) {
	return event.Event{}, r.err
}

func TestDirectionSourcePreservesEOF(t *testing.T) {
	source := newDirectionSource(
		failingReader{
			err: io.EOF,
		},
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
		defaultReadBuffer(),
	)

	source := newDirectionSource(reader)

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
		nil,
		DefaultOptions().Upstream.WriteTimeout,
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
		nil,
		DefaultOptions().Upstream.WriteTimeout,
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
