package drop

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

func TestZeroProbabilityKeepsEvent(t *testing.T) {
	transformer := newTestTransformer(t, 0, 42)
	input := event.Event{ID: "keep", Payload: []byte("payload")}
	got, err := transformer.Apply(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !got[0].Equal(input) {
		t.Fatalf("Apply returned %v, want [%v]", got, input)
	}
}

func TestUnitProbabilityDropsEvent(t *testing.T) {
	transformer := newTestTransformer(t, 1, 42)
	got, err := transformer.Apply(context.Background(), event.Event{ID: "drop"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("Apply returned %v, want no events", got)
	}
	if got := transformer.Metrics().RemovedEvents; got != 1 {
		t.Errorf("RemovedEvents = %d, want 1", got)
	}
}

func TestInvalidProbability(t *testing.T) {
	for _, probability := range []float64{-0.1, 1.1, math.NaN()} {
		if _, err := New(probability, 42); err == nil {
			t.Errorf("New(%v, 42) succeeded, want an error", probability)
		}
	}
}

func TestDeterministicSeed(t *testing.T) {
	first := newTestTransformer(t, 0.5, 42)
	second := newTestTransformer(t, 0.5, 42)
	ctx := context.Background()
	kept := 0
	const count = 32
	for i := 0; i < count; i++ {
		a, err := first.Apply(ctx, event.Event{})
		if err != nil {
			t.Fatal(err)
		}
		b, err := second.Apply(ctx, event.Event{})
		if err != nil {
			t.Fatal(err)
		}
		if len(a) != len(b) {
			t.Fatalf("event %d: same seed produced different output counts %d and %d", i, len(a), len(b))
		}
		kept += len(a)
	}
	if kept == 0 || kept == count {
		t.Fatalf("kept %d of %d events, want both kept and dropped events", kept, count)
	}
}
