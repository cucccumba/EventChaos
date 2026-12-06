package jsonl

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestNextReadsIndependentPayloads(t *testing.T) {
	const first = ` {"a":1} `
	const second = `[2,true]`
	// A small buffer forces the scanner to reuse storage for the second line.
	source := New(strings.NewReader(first+"\n"+second), len(first)+1)
	ctx := context.Background()
	one, err := source.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	two, err := source.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(one.Payload) != first || string(two.Payload) != second {
		t.Fatalf("got payloads %q and %q, want %q and %q", one.Payload, two.Payload, first, second)
	}
	if _, err := source.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v after final event, want EOF", err)
	}
}

func TestNextReportsInvalidLineAndContinues(t *testing.T) {
	source := New(strings.NewReader("1\n{\n3"), 16)
	ctx := context.Background()
	if _, err := source.Next(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Next(ctx); err == nil || err.Error() != "invalid JSON at line 2" {
		t.Fatalf("got %v, want invalid JSON at line 2", err)
	}
	if got, err := source.Next(ctx); err != nil || string(got.Payload) != "3" {
		t.Fatalf("got (%q, %v) after invalid line, want (3, nil)", got.Payload, err)
	}
}

func TestNextCanceledContextPreservesInput(t *testing.T) {
	source := New(strings.NewReader("true"), 16)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := source.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if got, err := source.Next(context.Background()); err != nil || string(got.Payload) != "true" {
		t.Fatalf("got (%q, %v) after cancellation, want (true, nil)", got.Payload, err)
	}
}

func TestNextPropagatesReaderError(t *testing.T) {
	want := errors.New("read failed")
	source := New(iotest.ErrReader(want), 16)
	if _, err := source.Next(context.Background()); !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func TestNextRejectsOversizedEvent(t *testing.T) {
	source := New(strings.NewReader("123456789\n"), 8)
	if _, err := source.Next(context.Background()); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("got %v for oversized event, want a size error", err)
	}
}
