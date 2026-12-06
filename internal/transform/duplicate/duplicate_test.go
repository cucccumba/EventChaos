package duplicate

import (
	"context"
	"math"
	"testing"

	"github.com/cucccumba/eventchaos/internal/event"
)

func newTestTransformer(t *testing.T, probability float64, seed int64) *Transformer {
	t.Helper()
	transformer, err := New(probability, seed)
	if err != nil {
		t.Fatalf("New(%v, %d): %v", probability, seed, err)
	}
	return transformer
}

func TestDuplicateAlways(t *testing.T) {
	transformer := newTestTransformer(t, 1.0, 42)

	input := event.Event{
		ID:      "event-1",
		Payload: []byte(`{"orderId": 123}`),
	}

	result, err := transformer.Apply(
		context.Background(),
		input,
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(result) != 2 {
		t.Fatalf("expected 2 events, got %d", len(result))
	}
	if got := transformer.Metrics().AddedEvents; got != 1 {
		t.Errorf("AddedEvents = %d, want 1", got)
	}

	if result[0].ID != result[1].ID {
		t.Fatal("duplicated event must preserve ID")
	}
}

func TestDuplicateNever(t *testing.T) {
	transformer := newTestTransformer(t, 0.0, 42)

	result, err := transformer.Apply(
		context.Background(),
		event.Event{ID: "event-1"},
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(result) != 1 {
		t.Fatalf("expected 1 event, got %d", len(result))
	}
}

func TestInvalidProbability(t *testing.T) {
	for _, probability := range []float64{-0.1, 1.1, math.NaN()} {
		if _, err := New(probability, 42); err == nil {
			t.Errorf("New(%v, 42) succeeded, want an error", probability)
		}
	}
}

func TestDuplicate(t *testing.T) {
	transformer := newTestTransformer(t, 1, 42)

	headers := make(map[string][]byte, 1)
	headers["key"] = []byte("value")
	input := event.Event{
		ID:      "event-1",
		Payload: []byte(`{"orderId": 123}`),
		Headers: headers,
	}

	result, err := transformer.Apply(
		context.Background(),
		input,
	)

	if err != nil {
		t.Fatal(err)
	}

	if len(result) != 2 {
		t.Fatalf("expected 2 event, got %d", len(result))
	}

	if !result[0].Equal(result[1]) {
		t.Fatal("Duplicated event not equals to original")
	}

	originalByte := result[0].Payload[0]
	result[1].Payload[0] ^= 0xff
	if result[0].Payload[0] != originalByte {
		t.Fatal("modifying the cloned payload changed the original payload")
	}
}

func TestDuplicateDeterministicSeed(t *testing.T) {
	sequence := func(seed int64) [32]int {
		t.Helper()
		transformer := newTestTransformer(t, 0.5, seed)

		var counts [32]int
		for i := range counts {
			result, err := transformer.Apply(context.Background(), event.Event{ID: "event-1"})
			if err != nil {
				t.Fatal(err)
			}
			counts[i] = len(result)
		}
		return counts
	}

	want := sequence(42)
	if got := sequence(42); got != want {
		t.Fatalf("seed 42 produced different event counts: got %v, want %v", got, want)
	}
	if sequence(43) == want {
		t.Fatal("seeds 42 and 43 produced identical event counts")
	}
}
