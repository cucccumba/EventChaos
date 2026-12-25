package engine

import (
	"context"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/schedule"
)

func TestEngineScheduleFlushWhileSourceBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const duration = 500 * time.Millisecond

		ctx, cancel := context.WithTimeout(
			t.Context(),
			2*time.Second,
		)
		defer cancel()

		release := make(chan struct{})
		reads := 0

		source := interruptibleTestSource{
			next: func(ctx context.Context) (event.Event, error) {
				reads++

				if reads == 1 {
					return event.Event{ID: "A"}, nil
				}

				select {
				case <-release:
					return event.Event{}, io.EOF

				case <-ctx.Done():
					return event.Event{}, context.Cause(ctx)
				}
			},
		}

		p, err := NewPipelineWithSteps(PipelineStep{
			Transformer: newReorderWindow(t, 5),
			Schedule: &schedule.Config{
				Duration: duration,
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		started := time.Now()
		var published []string

		sink := engineTestSink(func(e event.Event) error {
			published = append(published, e.ID)

			if elapsed := time.Since(started); elapsed != duration {
				t.Errorf(
					"published at %v, want %v",
					elapsed, duration,
				)
			}

			if len(published) == 1 {
				close(release)
			}

			return nil
		})

		stats, err := New(source, p, sink).Run(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if !slices.Equal(published, []string{"A"}) {
			t.Errorf("unexpected events: %v", published)
		}

		if reads != 2 {
			t.Errorf("reads = %d, want 2", reads)
		}

		if stats.InputEvents != 1 || stats.PublishedEvents != 1 {
			t.Errorf("unexpected stats: %+v", stats)
		}

		if stats.TerminationReason != SourceExhausted {
			t.Errorf(
				"unexpected termination: %v",
				stats.TerminationReason,
			)
		}

		if got := p.schedules[0].State(); got != schedule.Expired {
			t.Errorf("state = %v, want Expired", got)
		}

		checkNextFlushAt(t, p, time.Time{}, false)
	})
}

type schedulePublication struct {
	id string
	at time.Duration
}

type engineScheduleTest struct {
	p         *Pipeline
	input     chan string
	done      chan struct{}
	published []schedulePublication
	stats     Stats
	err       error
}

func startScheduleEngine(t *testing.T, steps ...PipelineStep) *engineScheduleTest {
	t.Helper()
	p, err := NewPipelineWithSteps(steps...)
	if err != nil {
		t.Fatal(err)
	}
	r := &engineScheduleTest{p: p, input: make(chan string), done: make(chan struct{})}
	source := interruptibleTestSource{next: func(ctx context.Context) (event.Event, error) {
		select {
		case id, ok := <-r.input:
			if !ok {
				return event.Event{}, io.EOF
			}
			return event.Event{ID: id}, nil
		case <-ctx.Done():
			return event.Event{}, context.Cause(ctx)
		}
	}}
	started := time.Now()
	sink := engineTestSink(func(e event.Event) error {
		r.published = append(r.published, schedulePublication{e.ID, time.Since(started)})
		return nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go func() {
		defer close(r.done)
		r.stats, r.err = New(source, p, sink).Run(ctx)
	}()
	return r
}

func (r *engineScheduleTest) send(t *testing.T, id string) {
	t.Helper()
	select {
	case r.input <- id:
	case <-r.done:
		t.Fatalf("engine stopped before input %s: %v", id, r.err)
	}
	synctest.Wait()
}

// Let the engine process all timers at this instant before inspecting the pipeline.
func advanceEngineTime(d time.Duration) {
	<-time.After(d)
	synctest.Wait()
}

func (r *engineScheduleTest) finish(t *testing.T, want ...schedulePublication) Stats {
	t.Helper()
	// Check while Next is still blocked so the final Flush cannot satisfy the test.
	if !slices.Equal(r.published, want) {
		t.Errorf("before EOF: published %v, want %v", r.published, want)
	}
	stages := r.p.Stats()
	for i, s := range r.p.schedules {
		if got := s.State(); got != schedule.Expired {
			t.Errorf("stage %d state = %v, want Expired", i, got)
		}
		if got := stages[i].BufferedEvents; got != 0 {
			t.Errorf("stage %d buffered events = %d, want 0", i, got)
		}
	}
	checkNextFlushAt(t, r.p, time.Time{}, false)
	close(r.input)
	<-r.done
	if r.err != nil {
		t.Fatal(r.err)
	}
	if !slices.Equal(r.published, want) {
		t.Errorf("after EOF: published %v, want %v", r.published, want)
	}
	n := uint64(len(want))
	if r.stats.InputEvents != n || r.stats.PublishedEvents != n || r.stats.TerminationReason != SourceExhausted {
		t.Errorf("unexpected engine stats: %+v", r.stats)
	}
	return r.stats
}

func TestEngineScheduleDelayedActivation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startScheduleEngine(t, PipelineStep{
			Transformer: newReorderWindow(t, 5),
			Schedule:    &schedule.Config{StartAfter: 500 * time.Millisecond, Duration: time.Second},
		})
		r.send(t, "A")
		advanceEngineTime(750 * time.Millisecond)
		r.send(t, "B")
		advanceEngineTime(750 * time.Millisecond)
		r.finish(t, schedulePublication{"A", 0}, schedulePublication{"B", 1500 * time.Millisecond})
	})
}

func TestEngineScheduleEventBasedActivation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startScheduleEngine(t, PipelineStep{
			Transformer: newReorderWindow(t, 5),
			Schedule:    &schedule.Config{StartAfterEvents: 2, Duration: time.Second},
		})
		r.send(t, "A")
		advanceEngineTime(100 * time.Millisecond)
		r.send(t, "B")
		checkNextFlushAt(t, r.p, time.Time{}, false)
		advanceEngineTime(400 * time.Millisecond)
		r.send(t, "C")
		checkNextFlushAt(t, r.p, time.Now().Add(time.Second), true)
		advanceEngineTime(time.Second)
		r.finish(t,
			schedulePublication{"A", 0},
			schedulePublication{"B", 100 * time.Millisecond},
			schedulePublication{"C", 1500 * time.Millisecond},
		)
	})
}

func TestEngineScheduleBeforeTransformerTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startScheduleEngine(t, PipelineStep{
			Transformer: testReorderWindow(t, 5, 2*time.Second),
			Schedule:    &schedule.Config{Duration: 500 * time.Millisecond},
		})
		r.send(t, "A")
		advanceEngineTime(500 * time.Millisecond)
		checkNextFlushAt(t, r.p, time.Time{}, false)
		advanceEngineTime(1500 * time.Millisecond)
		r.finish(t, schedulePublication{"A", 500 * time.Millisecond})
	})
}

func TestEngineTransformerTimeoutBeforeSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startScheduleEngine(t, PipelineStep{
			Transformer: testReorderWindow(t, 5, 500*time.Millisecond),
			Schedule:    &schedule.Config{Duration: 2 * time.Second},
		})
		deadline := time.Now().Add(2 * time.Second)
		r.send(t, "A")
		advanceEngineTime(500 * time.Millisecond)
		if got := r.p.schedules[0].State(); got != schedule.Active {
			t.Errorf("after timed flush: state = %v, want Active", got)
		}
		checkNextFlushAt(t, r.p, deadline, true)
		advanceEngineTime(1300 * time.Millisecond)
		r.send(t, "B")
		checkNextFlushAt(t, r.p, deadline, true)
		advanceEngineTime(200 * time.Millisecond)
		r.finish(t, schedulePublication{"A", 500 * time.Millisecond}, schedulePublication{"B", 2 * time.Second})
	})
}

func TestEngineScheduleContinuesAfterExpiration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startScheduleEngine(t, PipelineStep{
			Transformer: newReorderWindow(t, 5),
			Schedule:    &schedule.Config{Duration: 500 * time.Millisecond},
		})
		r.send(t, "A")
		advanceEngineTime(time.Second)
		r.send(t, "B")
		advanceEngineTime(500 * time.Millisecond)
		r.send(t, "C")
		stats := r.finish(t,
			schedulePublication{"A", 500 * time.Millisecond},
			schedulePublication{"B", time.Second},
			schedulePublication{"C", 1500 * time.Millisecond},
		)
		if s := stats.Transformers[0]; s.InputEvents != 1 || s.OutputEvents != 1 || s.BufferedEvents != 0 {
			t.Errorf("unexpected reorder stats: %+v", s)
		}
	})
}

func TestEngineMultipleScheduleDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startScheduleEngine(t,
			PipelineStep{Transformer: newReorderWindow(t, 5), Schedule: &schedule.Config{Duration: 500 * time.Millisecond}},
			PipelineStep{Transformer: newReorderWindow(t, 5), Schedule: &schedule.Config{Duration: time.Second}},
		)
		r.send(t, "A")
		advanceEngineTime(500 * time.Millisecond)
		stages := r.p.Stats()
		if stages[0].BufferedEvents != 0 || stages[1].BufferedEvents != 1 || len(r.published) != 0 {
			t.Errorf("at 500ms: stages = %+v, published = %v", stages, r.published)
		}
		checkNextFlushAt(t, r.p, time.Now().Add(500*time.Millisecond), true)
		advanceEngineTime(500 * time.Millisecond)
		stats := r.finish(t, schedulePublication{"A", time.Second})
		for i, s := range stats.Transformers {
			if s.InputEvents != 1 || s.OutputEvents != 1 || s.BufferedEvents != 0 {
				t.Errorf("unexpected stage %d stats: %+v", i, s)
			}
		}
	})
}
