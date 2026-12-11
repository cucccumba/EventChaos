package retry

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestBackoffExponentialGrowth(t *testing.T) {
	b := NewBackoff(time.Second, time.Minute, 0)
	for _, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second} {
		if got := b.Next(); got != want {
			t.Fatalf("Next() = %v, want %v", got, want)
		}
	}
}

func TestBackoffMaximum(t *testing.T) {
	b := NewBackoff(2*time.Second, 5*time.Second, 0)
	for _, want := range []time.Duration{2 * time.Second, 4 * time.Second, 5 * time.Second, 5 * time.Second} {
		if got := b.Next(); got != want {
			t.Fatalf("Next() = %v, want %v", got, want)
		}
	}
}

func TestBackoffJitterBounds(t *testing.T) {
	b := NewBackoff(time.Second, 4*time.Second, 0.25)
	for i := 0; i < 64; i++ {
		upper := time.Second << min(i, 2)
		lower := upper * 3 / 4
		if got := b.Next(); got < lower || got > upper {
			t.Fatalf("Next() on step %d = %v, want within [%v, %v]", i, got, lower, upper)
		}
	}
}

func TestBackoffReset(t *testing.T) {
	b := NewBackoff(time.Second, 4*time.Second, 0)
	b.Next()
	b.Next()
	b.Reset()
	for _, want := range []time.Duration{time.Second, 2 * time.Second} {
		if got := b.Next(); got != want {
			t.Fatalf("Next() after Reset() = %v, want %v", got, want)
		}
	}
}

func TestWaitCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		time.AfterFunc(time.Second, cancel)

		start := time.Now()
		if err := Wait(ctx, time.Hour); err != context.Canceled {
			t.Fatalf("Wait() = %v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatalf("Wait() returned after %v, want %v", elapsed, time.Second)
		}
	})
}
