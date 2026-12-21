package reorder

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
)

func newTransformer(t *testing.T, window int) *Transformer {
	t.Helper()
	tr, err := New(window, 42)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func apply(t *testing.T, tr *Transformer, i int) []event.Event {
	t.Helper()
	out, err := tr.Apply(context.Background(), testEvent(i))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func flush(t *testing.T, tr *Transformer) []event.Event {
	t.Helper()
	out, err := tr.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func testEvent(i int) event.Event {
	id := strconv.Itoa(i)
	return event.Event{
		ID: id, Key: []byte("key-" + id), Payload: []byte("payload-" + id),
		Headers: map[string][]byte{"index": []byte(id)}, Timestamp: time.Unix(int64(i), 0),
	}
}

func checkWindow(t *testing.T, got []event.Event, first, size int) {
	t.Helper()
	if len(got) != size {
		t.Fatalf("window starting at %d: got %d events, want %d", first, len(got), size)
	}
	for i := first; i < first+size; i++ {
		if !slices.ContainsFunc(got, testEvent(i).Equal) {
			t.Fatalf("window starting at %d missing event %d: %v", first, i, got)
		}
	}
}

func BenchmarkFullWindow(b *testing.B) {
	const window = 64
	tr, err := New(window, 42)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	e := testEvent(0)
	b.ReportAllocs()
	for b.Loop() {
		for range window {
			if _, err := tr.Apply(ctx, e); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func TestWindowBoundaries(t *testing.T) {
	for _, window := range []int{-1, 0, 1} {
		if _, err := New(window, 42); err == nil {
			t.Errorf("New(%d, 42) succeeded", window)
		}
	}
	for _, window := range []int{2, 5} {
		tr := newTransformer(t, window)
		for i := 0; i < 3*window; i++ {
			got := apply(t, tr, i)
			if (i+1)%window == 0 {
				checkWindow(t, got, i+1-window, window)
			} else if len(got) != 0 {
				t.Fatalf("window %d emitted early at event %d: %v", window, i, got)
			}
		}
		checkWindow(t, flush(t, tr), 3*window, 0)
	}
}

const testFlushTimeout = 500 * time.Millisecond

func newTimedTransformer(t *testing.T, timeout time.Duration) (*Transformer, *time.Time) {
	t.Helper()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tr, err := NewWithFlushTimeout(5, 42, timeout)
	if err != nil {
		t.Fatal(err)
	}
	tr.now = func() time.Time { return now }
	return tr, &now
}

func checkDeadline(t *testing.T, tr *Transformer, want time.Time) {
	t.Helper()
	got, ok := tr.NextFlushAt()
	if !got.Equal(want) || ok != !want.IsZero() {
		t.Fatalf("NextFlushAt() = (%v, %t), want (%v, %t)", got, ok, want, !want.IsZero())
	}
}

func flushDue(t *testing.T, tr *Transformer, now time.Time) []event.Event {
	t.Helper()
	out, err := tr.FlushDue(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestNextFlushAtEmptyBuffer(t *testing.T) {
	tr, _ := newTimedTransformer(t, testFlushTimeout)
	checkDeadline(t, tr, time.Time{})
}

func TestNextFlushAtDisabled(t *testing.T) {
	tr, _ := newTimedTransformer(t, 0)
	apply(t, tr, 0)
	checkDeadline(t, tr, time.Time{})
}

func TestNextFlushAtFirstEvent(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	*now = now.Add(time.Second)
	apply(t, tr, 0)
	checkDeadline(t, tr, now.Add(testFlushTimeout))
}

func TestNextFlushAtUnchanged(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	apply(t, tr, 0)
	want := now.Add(testFlushTimeout)
	*now = now.Add(testFlushTimeout / 2)
	apply(t, tr, 1)
	checkDeadline(t, tr, want)
}

func TestFlushDueBeforeDeadline(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	apply(t, tr, 0)
	deadline := now.Add(testFlushTimeout)
	*now = deadline.Add(-time.Nanosecond)
	checkWindow(t, flushDue(t, tr, *now), 0, 0)
	checkDeadline(t, tr, deadline)
	checkWindow(t, flush(t, tr), 0, 1)
}

func TestFlushDueAtDeadline(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	apply(t, tr, 0)
	apply(t, tr, 1)
	*now = now.Add(testFlushTimeout)
	checkWindow(t, flushDue(t, tr, *now), 0, 2)
}

func TestFlushDueAfterDeadline(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	apply(t, tr, 0)
	*now = now.Add(testFlushTimeout + time.Nanosecond)
	checkWindow(t, flushDue(t, tr, *now), 0, 1)
}

func TestFlushDueCanceledContext(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	apply(t, tr, 0)
	*now = now.Add(testFlushTimeout)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out, err := tr.FlushDue(ctx, *now)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("FlushDue() error = %v, want context.Canceled", err)
	}
	checkWindow(t, out, 0, 0)
	checkDeadline(t, tr, *now)
	checkWindow(t, flushDue(t, tr, *now), 0, 1)
}

func TestFlushDueResetsDeadline(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	apply(t, tr, 0)
	*now = now.Add(testFlushTimeout)
	checkDeadline(t, tr, *now)
	checkWindow(t, flushDue(t, tr, *now), 0, 1)
	checkDeadline(t, tr, time.Time{})
	checkWindow(t, flushDue(t, tr, *now), 0, 0)
}

func TestFullWindowResetsDeadline(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	for i := 0; i < 4; i++ {
		checkWindow(t, apply(t, tr, i), 0, 0)
	}
	checkDeadline(t, tr, now.Add(testFlushTimeout))
	checkWindow(t, apply(t, tr, 4), 0, 5)
	checkDeadline(t, tr, time.Time{})
}

func TestFlushResetsDeadline(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	apply(t, tr, 0)
	checkDeadline(t, tr, now.Add(testFlushTimeout))
	checkWindow(t, flush(t, tr), 0, 1)
	checkDeadline(t, tr, time.Time{})
}

func TestNextWindowDeadline(t *testing.T) {
	tr, now := newTimedTransformer(t, testFlushTimeout)
	apply(t, tr, 0)
	checkDeadline(t, tr, now.Add(testFlushTimeout))
	*now = now.Add(testFlushTimeout)
	checkWindow(t, flushDue(t, tr, *now), 0, 1)
	*now = now.Add(time.Second)
	apply(t, tr, 1)
	checkDeadline(t, tr, now.Add(testFlushTimeout))
}

func TestNegativeFlushTimeout(t *testing.T) {
	if _, err := NewWithFlushTimeout(5, 42, -time.Nanosecond); err == nil {
		t.Fatal("NewWithFlushTimeout accepted a negative timeout")
	}
}

func TestFlushAndRetainedResults(t *testing.T) {
	tr := newTransformer(t, 3)
	checkWindow(t, flush(t, tr), 0, 0)
	apply(t, tr, 0)
	apply(t, tr, 1)
	full := apply(t, tr, 2)
	fullSnapshot := slices.Clone(full)

	apply(t, tr, 3)
	apply(t, tr, 4)
	if got := tr.Metrics().BufferedEvents; got != 2 {
		t.Errorf("BufferedEvents before Flush = %d, want 2", got)
	}
	partial := flush(t, tr)
	if got := tr.Metrics().BufferedEvents; got != 0 {
		t.Errorf("BufferedEvents after Flush = %d, want 0", got)
	}
	checkWindow(t, partial, 3, 2)
	partialSnapshot := slices.Clone(partial)
	checkWindow(t, flush(t, tr), 5, 0)

	apply(t, tr, 5)
	apply(t, tr, 6)
	checkWindow(t, apply(t, tr, 7), 5, 3)
	if !slices.EqualFunc(full, fullSnapshot, event.Event.Equal) {
		t.Fatalf("Apply result changed from %v to %v", fullSnapshot, full)
	}
	if !slices.EqualFunc(partial, partialSnapshot, event.Event.Equal) {
		t.Fatalf("Flush result changed from %v to %v", partialSnapshot, partial)
	}
}

func TestSeedReproducesOrder(t *testing.T) {
	run := func() ([]event.Event, metrics.TransformerMetrics) {
		tr := newTransformer(t, 5)
		var out []event.Event
		for i := 0; i < 18; i++ {
			out = append(out, apply(t, tr, i)...)
		}
		out = append(out, flush(t, tr)...)
		return out, tr.Metrics()
	}
	first, firstMetrics := run()
	second, secondMetrics := run()
	if firstMetrics != secondMetrics {
		t.Errorf("same seed produced different metrics: %+v and %+v", firstMetrics, secondMetrics)
	}
	if !slices.EqualFunc(first, second, event.Event.Equal) {
		t.Fatalf("same seed produced different orders: %v and %v", first, second)
	}
	ordered := true
	for i, e := range first {
		if e.ID != strconv.Itoa(i) {
			ordered = false
			break
		}
	}
	if ordered {
		t.Fatal("expected the fixed seed to reorder the input")
	}
}

func TestContextCancellation(t *testing.T) {
	tr := newTransformer(t, 3)

	apply(t, tr, 0)

	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	cancel()

	out, err := tr.Apply(ctx, testEvent(1))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if len(out) != 0 {
		t.Fatal("canceled Apply must not emit events")
	}

	out, err = tr.Flush(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if len(out) != 0 {
		t.Fatal("canceled Flush must not emit events")
	}

	if got := tr.Metrics(); got.RemovedEvents != 0 || got.BufferedEvents != 1 {
		t.Errorf("metrics after cancellation = %+v, want 0 removed and 1 buffered", got)
	}
	checkWindow(t, flush(t, tr), 0, 1)
}

func TestReorderedEventsMetrics(t *testing.T) {
	tr := newTransformer(t, 5)

	var out []event.Event

	for i := 0; i < 18; i++ {
		out = append(out, apply(t, tr, i)...)
	}

	out = append(out, flush(t, tr)...)

	var expected uint64

	for i, e := range out {
		if e.ID != strconv.Itoa(i) {
			expected++
		}
	}

	got := tr.Metrics()

	if got.ReorderedEvents != expected {
		t.Errorf(
			"ReorderedEvents = %d, want %d",
			got.ReorderedEvents,
			expected,
		)
	}

	if got.BufferedEvents != 0 {
		t.Error("buffer must be empty after Flush")
	}

	if got.AddedEvents != 0 || got.RemovedEvents != 0 {
		t.Error("reorder must not add or remove events")
	}
}
