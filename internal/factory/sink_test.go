package factory

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func TestBuildStdoutSink(t *testing.T) {
	var output bytes.Buffer

	sink, cleanup, err := BuildSink(
		context.Background(),
		scenario.StdoutSinkConfig{},
		&output,
	)
	if err != nil {
		t.Fatal(err)
	}

	if cleanup == nil {
		t.Fatal("expected cleanup function")
	}

	err = sink.Publish(
		context.Background(),
		event.Event{
			Payload: []byte(`{"id":1}`),
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	expected := "{\"id\":1}\n"

	if output.String() != expected {
		t.Fatalf(
			"expected %q, got %q",
			expected,
			output.String(),
		)
	}

	if err := cleanup(); err != nil {
		t.Fatal(err)
	}
}

func TestBuildSinkInvalidConfig(t *testing.T) {
	var output bytes.Buffer

	sink, cleanup, err := BuildSink(
		context.Background(),
		nil,
		&output,
	)

	if err == nil {
		t.Fatal("expected an error")
	}

	if !strings.Contains(
		err.Error(),
		"unsupported sink config",
	) {
		t.Fatalf("unexpected error: %v", err)
	}

	if sink != nil || cleanup != nil {
		t.Fatal("expected nil sink and cleanup")
	}
}

func TestBuildSinkNilWriter(t *testing.T) {
	sink, cleanup, err := BuildSink(
		context.Background(),
		scenario.StdoutSinkConfig{},
		nil,
	)

	if err == nil {
		t.Fatal("expected an error")
	}

	if !strings.Contains(
		err.Error(),
		"stdout writer is required",
	) {
		t.Fatalf("unexpected error: %v", err)
	}

	if sink != nil || cleanup != nil {
		t.Fatal("expected nil sink and cleanup")
	}
}

func TestBuildSinkCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	cancel()

	var output bytes.Buffer

	sink, cleanup, err := BuildSink(
		ctx,
		scenario.StdoutSinkConfig{},
		&output,
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}

	if sink != nil || cleanup != nil {
		t.Fatal("expected nil sink and cleanup")
	}
}

type closeTrackingWriter struct {
	bytes.Buffer
	closed bool
}

func (w *closeTrackingWriter) Close() error {
	w.closed = true
	return nil
}

func TestSinkDoesNotOwnWriter(t *testing.T) {
	writer := &closeTrackingWriter{}

	_, cleanup, err := BuildSink(
		context.Background(),
		scenario.StdoutSinkConfig{},
		writer,
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := cleanup(); err != nil {
		t.Fatal(err)
	}

	if writer.closed {
		t.Fatal("sink closed externally owned writer")
	}
}
