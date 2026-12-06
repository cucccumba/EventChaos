package sync_delay

import (
	"context"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
)

func TestNewRejectsInvalidParameters(t *testing.T) {
	for _, tc := range []struct {
		name        string
		probability float64
		min, max    time.Duration
	}{
		{"negative probability", -0.1, 0, 0},
		{"probability above one", 1.1, 0, 0},
		{"NaN probability", math.NaN(), 0, 0},
		{"negative minimum", 1, -1, 0},
		{"maximum below minimum", 1, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.probability, tc.min, tc.max, 42); err == nil {
				t.Fatal("New accepted invalid parameters")
			}
		})
	}
}

func newTestTransformer(t *testing.T, probability float64, min, max time.Duration) *Transformer {
	t.Helper()
	tr, err := New(probability, min, max, 42)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func TestApplyFixedDelay(t *testing.T) {
	for _, tc := range []struct {
		name               string
		probability        float64
		delay, wantElapsed time.Duration
	}{
		{"disabled", 0, time.Second, 0},
		{"zero delay", 1, 0, 0},
		{"always delayed", 1, time.Second, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr := newTestTransformer(t, tc.probability, tc.delay, tc.delay)
				want := event.Event{
					ID: "evt", Key: []byte("key"), Payload: []byte("data"),
					Headers: map[string][]byte{"source": []byte("test")}, Timestamp: time.Now(),
				}
				for i := uint64(1); i <= 3; i++ {
					start := time.Now()
					got, err := tr.Apply(context.Background(), want.Clone())
					if err != nil || len(got) != 1 || !got[0].Equal(want) {
						t.Fatalf("Apply returned %v, %v; want original event", got, err)
					}
					if elapsed := time.Since(start); elapsed != tc.wantElapsed {
						t.Fatalf("Apply took %v, want %v", elapsed, tc.wantElapsed)
					}
					var wantCount uint64
					if tc.wantElapsed > 0 {
						wantCount = i
					}
					if count := tr.Metrics().DelayedEvents; count != wantCount {
						t.Fatalf("DelayedEvents = %d, want %d", count, wantCount)
					}
				}
			})
		})
	}
}

func TestRandomDelaysWithSameSeed(t *testing.T) {
	const min, max = time.Second, time.Minute
	a := newTestTransformer(t, 1, min, max)
	b := newTestTransformer(t, 1, min, max)
	seen := make(map[time.Duration]bool)
	for i := 0; i < 32; i++ {
		d := a.nextDelay()
		if d < min || d > max {
			t.Fatalf("delay %v outside [%v, %v]", d, min, max)
		}
		if other := b.nextDelay(); other != d {
			t.Fatalf("same seed produced %v and %v at draw %d", d, other, i)
		}
		seen[d] = true
	}
	if len(seen) < 2 {
		t.Fatal("random delay never varied")
	}
}

func TestApplyCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTestTransformer(t, 1, time.Minute, time.Minute)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		time.AfterFunc(time.Second, cancel)
		start := time.Now()
		for i := 0; i < 2; i++ {
			got, err := tr.Apply(ctx, event.Event{})
			if len(got) != 0 || err != context.Canceled {
				t.Fatalf("Apply returned %v, %v; want no events and context.Canceled", got, err)
			}
			if elapsed := time.Since(start); elapsed != time.Second {
				t.Fatalf("Apply returned after %v, want cancellation at 1s", elapsed)
			}
		}
		if count := tr.Metrics().DelayedEvents; count != 0 {
			t.Fatalf("canceled events counted as delayed: %d", count)
		}
	})
}

func TestFlush(t *testing.T) {
	tr := newTestTransformer(t, 1, 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if got, err := tr.Flush(ctx); len(got) != 0 || err != nil {
		t.Fatalf("Flush returned %v, %v; want no events and nil error", got, err)
	}
	cancel()
	if got, err := tr.Flush(ctx); len(got) != 0 || err != context.Canceled {
		t.Fatalf("Flush returned %v, %v; want no events and context.Canceled", got, err)
	}
}
