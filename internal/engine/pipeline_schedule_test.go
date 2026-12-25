package engine

import (
	"slices"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/matcher"
	"github.com/cucccumba/eventchaos/internal/schedule"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
)

func newReorderWindow(t *testing.T, size int) *reorder.Transformer {
	t.Helper()
	window, err := reorder.New(size, 42)
	if err != nil {
		t.Fatal(err)
	}
	return window
}

func scheduledReorder(t *testing.T, size int, downstream ...PipelineStep) *conditionalReorderTest {
	t.Helper()
	steps := []PipelineStep{{
		Transformer: newReorderWindow(t, size),
		Schedule:    &schedule.Config{MaxEvents: 3},
	}}
	return &conditionalReorderTest{p: newScheduledTestPipeline(t, append(steps, downstream...)...)}
}

// Only the flushed prefix may be shuffled. Bypassed events must follow it in order.
func checkReorderedIDs(t *testing.T, ids []string, prefix int, want ...string) {
	t.Helper()
	if len(ids) != len(want) {
		t.Fatalf("emitted %v, want %d events", ids, len(want))
	}
	got := slices.Clone(ids)
	slices.Sort(got[:prefix])
	if !slices.Equal(got, want) {
		t.Errorf("emitted %v, want %v after sorting first %d IDs", ids, want, prefix)
	}
}

func TestScheduledReorderPartialWindow(t *testing.T) {
	r := scheduledReorder(t, 5)
	for _, tt := range []struct {
		id               string
		buffered, output uint64
		published        int
	}{
		{"A", 1, 0, 0},
		{"B", 2, 0, 0},
		{"C", 0, 3, 3},
		{"D", 0, 3, 4},
	} {
		r.process(t, "", tt.id)
		stats := r.p.Stats()[0]
		if stats.BufferedEvents != tt.buffered || stats.OutputEvents != tt.output || len(r.ids) != tt.published {
			t.Fatalf("after %s: buffered/output/published = %d/%d/%d, want %d/%d/%d",
				tt.id, stats.BufferedEvents, stats.OutputEvents, len(r.ids), tt.buffered, tt.output, tt.published)
		}
	}
	checkReorderedIDs(t, r.ids, 3, "A", "B", "C", "D")
}

func TestScheduledReorderFullWindow(t *testing.T) {
	r := scheduledReorder(t, 3)
	r.process(t, "", "A", "B", "C", "D")
	checkReorderedIDs(t, r.ids, 3, "A", "B", "C", "D")
	stats := r.p.Stats()[0]
	if stats.InputEvents != 3 || stats.OutputEvents != 3 || stats.BufferedEvents != 0 {
		t.Errorf("want 3 inputs, 3 outputs and an empty buffer, got %+v", stats)
	}
}

func TestScheduledReorderLastEventUnmatched(t *testing.T) {
	r := &conditionalReorderTest{p: newScheduledTestPipeline(t, PipelineStep{
		Transformer: newReorderWindow(t, 5),
		Matcher:     matcher.KeyMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("match")}},
		Schedule:    &schedule.Config{MaxEvents: 3},
	})}
	r.process(t, "match", "A", "B")
	r.process(t, "other", "X")
	checkReorderedIDs(t, r.ids, 2, "A", "B", "X")
	r.process(t, "match", "C")
	checkReorderedIDs(t, r.ids, 2, "A", "B", "X", "C")
	stats := r.p.Stats()[0]
	if stats.MatchedEvents != 2 || stats.SkippedEvents != 1 ||
		stats.InputEvents != 2 || stats.OutputEvents != 2 || stats.BufferedEvents != 0 {
		t.Errorf("want 2 matches, 1 skip, 2 inputs, 2 outputs and an empty buffer, got %+v", stats)
	}
}

func TestScheduledReorderFlushOnlyOnce(t *testing.T) {
	flushCalls := 0
	stage := pipelineTestStage{
		name: "counting",
		apply: func(e event.Event) ([]event.Event, error) {
			return []event.Event{e}, nil
		},
		flush: func() ([]event.Event, error) {
			flushCalls++
			return nil, nil
		},
	}
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: stage,
		Schedule:    &schedule.Config{MaxEvents: 2},
	})
	for i, id := range []string{"A", "B", "C", "D", "E"} {
		if err := p.Process(t.Context(), event.Event{ID: id}, func(event.Event) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if want := min(i, 1); flushCalls != want {
			t.Fatalf("after %s: Flush called %d times, want %d", id, flushCalls, want)
		}
	}
}

func TestScheduledReorderDownstream(t *testing.T) {
	r := scheduledReorder(t, 5, PipelineStep{Transformer: duplicateTestStage()})
	r.process(t, "", "A", "B", "C")
	checkReorderedIDs(t, r.ids, 6, "A", "A", "B", "B", "C", "C")
	r.process(t, "", "D")
	checkReorderedIDs(t, r.ids, 6, "A", "A", "B", "B", "C", "C", "D", "D")
	stats := r.p.Stats()
	if stats[0].InputEvents != 3 || stats[0].OutputEvents != 3 ||
		stats[1].InputEvents != 4 || stats[1].OutputEvents != 8 {
		t.Errorf("want reorder input/output 3/3 and duplicate 4/8, got %+v", stats)
	}
}

func TestScheduledReorderDownstreamSchedule(t *testing.T) {
	r := scheduledReorder(t, 5, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{MaxEvents: 2},
	})
	r.process(t, "", "A", "B", "C")
	if len(r.ids) != 5 {
		t.Fatalf("after C: emitted %v, want 5 events", r.ids)
	}
	if r.ids[0] != r.ids[1] || r.ids[2] != r.ids[3] {
		t.Fatalf("expected the first two flushed events to be duplicated, got %v", r.ids)
	}
	checkReorderedIDs(t, []string{r.ids[0], r.ids[2], r.ids[4]}, 3, "A", "B", "C")
	for i, s := range r.p.schedules {
		if s.State() != schedule.Expired {
			t.Errorf("after C: step %d state = %v, want Expired", i, s.State())
		}
	}
	r.process(t, "", "D")
	if len(r.ids) != 6 || r.ids[5] != "D" {
		t.Errorf("expected one final D, got %v", r.ids)
	}
	stats := r.p.Stats()
	if stats[0].InputEvents != 3 || stats[0].OutputEvents != 3 ||
		stats[1].InputEvents != 2 || stats[1].OutputEvents != 4 {
		t.Errorf("want reorder input/output 3/3 and duplicate 2/4, got %+v", stats)
	}
}

func TestScheduledReorderClearsDeadline(t *testing.T) {
	window, err := reorder.NewWithFlushTimeout(5, 42, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	r := &conditionalReorderTest{p: newScheduledTestPipeline(t, PipelineStep{
		Transformer: window,
		Schedule:    &schedule.Config{MaxEvents: 2},
	})}
	r.process(t, "", "A")
	if _, ok := r.p.NextFlushAt(); !ok {
		t.Fatal("expected active reorder deadline")
	}
	r.process(t, "", "B")
	checkNextFlushAt(t, r.p, time.Time{}, false)
	if got := window.Metrics().BufferedEvents; got != 0 {
		t.Errorf("buffered events = %d, want 0", got)
	}
	checkReorderedIDs(t, r.ids, 2, "A", "B")
}

func TestScheduledReorderFinalFlush(t *testing.T) {
	r := scheduledReorder(t, 5)
	r.process(t, "", "A", "B", "C")
	checkReorderedIDs(t, r.ids, 3, "A", "B", "C")
	before := slices.Clone(r.ids)
	if err := r.p.Flush(t.Context(), r.emit); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.ids, before) {
		t.Errorf("after final Flush: emitted %v, want %v", r.ids, before)
	}
	if got := r.p.Stats()[0].OutputEvents; got != 3 {
		t.Errorf("output events = %d, want 3", got)
	}
}

func TestScheduledReorderDurationExpiration(t *testing.T) {
	window := newReorderWindow(t, 5)
	// Preload the buffer outside the pipeline so its first event sees an expired window.
	for _, id := range []string{"A", "B"} {
		if _, err := window.Apply(t.Context(), event.Event{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	r := &conditionalReorderTest{p: newScheduledTestPipeline(t, PipelineStep{
		Transformer: window,
		Schedule:    &schedule.Config{Duration: time.Minute},
	})}
	r.process(t, "", "C")
	checkReorderedIDs(t, r.ids, 2, "A", "B", "C")
	if got := window.Metrics().BufferedEvents; got != 0 {
		t.Errorf("buffered events = %d, want 0", got)
	}
	if got := r.p.schedules[0].State(); got != schedule.Expired {
		t.Errorf("state = %v, want Expired", got)
	}
}
