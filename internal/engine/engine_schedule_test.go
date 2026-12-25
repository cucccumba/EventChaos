package engine

import (
	"context"
	"errors"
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
	sent      uint64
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
		r.sent++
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
		if got := stages[i].BufferedEvents; got != 0 {
			t.Errorf("stage %d buffered events = %d, want 0", i, got)
		}
		if s == nil {
			continue
		}
		if got := s.State(); got != schedule.Expired {
			t.Errorf("stage %d state = %v, want Expired", i, got)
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
	if r.stats.InputEvents != r.sent || r.stats.PublishedEvents != uint64(len(want)) ||
		r.stats.TerminationReason != SourceExhausted {
		t.Errorf("unexpected engine stats: %+v", r.stats)
	}
	return r.stats
}

func TestEngineScheduleUnscheduledDuplicate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := startScheduleEngine(t,
			PipelineStep{Transformer: newReorderWindow(t, 5), Schedule: &schedule.Config{Duration: time.Second}},
			PipelineStep{Transformer: duplicateTestStage()},
		)
		r.send(t, "A")
		advanceEngineTime(time.Second)
		r.finish(t, schedulePublication{"A", time.Second}, schedulePublication{"A", time.Second})
	})
}

func newEngineSchedulePipeline(t *testing.T, duration time.Duration) *Pipeline {
	t.Helper()
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: newReorderWindow(t, 5),
		Schedule:    &schedule.Config{Duration: duration},
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// The read after the last event must be interrupted and joined before Run returns.
func blockingScheduleSource(ids ...string) (interruptibleTestSource, func(*testing.T)) {
	reads := 0
	stopped := false
	source := interruptibleTestSource{next: func(ctx context.Context) (event.Event, error) {
		reads++
		if reads <= len(ids) {
			return event.Event{ID: ids[reads-1]}, nil
		}
		<-ctx.Done()
		stopped = true
		return event.Event{}, context.Cause(ctx)
	}}
	checkStopped := func(t *testing.T) {
		t.Helper()
		if reads != len(ids)+1 || !stopped {
			t.Errorf("reads = %d, stopped = %t, want %d reads and stopped", reads, stopped, len(ids)+1)
		}
	}
	return source, checkStopped
}

func checkScheduleAbort(t *testing.T, p *Pipeline, stats Stats, elapsed time.Duration) {
	t.Helper()
	if stats.InputEvents != 1 || stats.PublishedEvents != 0 || stats.Duration != elapsed {
		t.Errorf("expected one input and no publications after %v, got %+v", elapsed, stats)
	}
	s := stats.Transformers[0]
	if s.BufferedEvents != 1 || s.OutputEvents != 0 || s.ApplyErrors != 0 || s.FlushErrors != 0 {
		t.Errorf("expected one buffered event and no transformer errors, got %+v", s)
	}
	if got := p.schedules[0].State(); got != schedule.Active {
		t.Errorf("state = %v, want Active", got)
	}
}

func TestEngineScheduleCanceledBeforeExpiration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		failure := errors.New("shutdown requested")
		time.AfterFunc(500*time.Millisecond, func() { cancel(failure) })

		source, checkStopped := blockingScheduleSource("A")
		p := newEngineSchedulePipeline(t, time.Second)
		stats, err := New(source, p, engineTestSink(unexpectedEmit(t))).Run(ctx)
		checkStopped(t)
		if !errors.Is(err, failure) {
			t.Fatalf("Run error = %v, want %v", err, failure)
		}
		checkScheduleAbort(t, p, stats, 500*time.Millisecond)
	})
}

func TestEngineScheduleMaxPublishedEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source, checkStopped := blockingScheduleSource("A", "B", "C")
		p := newEngineSchedulePipeline(t, time.Second)
		var published []string
		sink := engineTestSink(func(e event.Event) error {
			published = append(published, e.ID)
			return nil
		})
		stats, err := New(source, p, sink).RunWithLimits(t.Context(), EventLimits{MaxPublishedEvents: 2})
		checkStopped(t)
		if err != nil {
			t.Fatal(err)
		}
		if stats.TerminationReason != MaxPublishedEvents || stats.Duration != time.Second ||
			stats.InputEvents != 3 || stats.PublishedEvents != 2 || len(published) != 2 {
			t.Fatalf("published %v, stats %+v", published, stats)
		}
		if published[0] == published[1] {
			t.Errorf("expected distinct events, got %v", published)
		}
		s := stats.Transformers[0]
		if s.InputEvents != 3 || s.OutputEvents != 3 || s.BufferedEvents != 0 || s.FlushErrors != 0 {
			t.Errorf("unexpected reorder stats: %+v", s)
		}
		if got := p.schedules[0].State(); got != schedule.Expired {
			t.Errorf("state = %v, want Expired", got)
		}
	})
}

func TestEngineScheduleMaxInputEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := &engineTestSource{ids: []string{"A", "B", "C"}, end: io.EOF}
		p := newEngineSchedulePipeline(t, time.Second)
		r := &conditionalReorderTest{p: p}
		engine := New(interruptibleTestSource{next: input.Next}, p, engineTestSink(r.emit))
		stats, err := engine.RunWithLimits(t.Context(), EventLimits{MaxInputEvents: 2})
		if err != nil {
			t.Fatal(err)
		}
		checkReorderedIDs(t, r.ids, 2, "A", "B")
		if input.reads != 2 || stats.TerminationReason != MaxInputEvents || stats.Duration != 0 ||
			stats.InputEvents != 2 || stats.PublishedEvents != 2 || stats.Transformers[0].BufferedEvents != 0 {
			t.Errorf("reads = %d, stats %+v", input.reads, stats)
		}
		if got := p.schedules[0].State(); got != schedule.Active {
			t.Errorf("state = %v, want Active", got)
		}
	})
}

func TestEngineScheduleMaxDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		source, checkStopped := blockingScheduleSource("A")
		p := newEngineSchedulePipeline(t, 2*time.Second)
		stats, err := New(source, p, engineTestSink(unexpectedEmit(t))).Run(ctx)
		checkStopped(t)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run error = %v, want DeadlineExceeded", err)
		}
		checkScheduleAbort(t, p, stats, 500*time.Millisecond)
	})
}

func TestEngineScheduleSinkError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source, checkStopped := blockingScheduleSource("A", "B", "C")
		p := newEngineSchedulePipeline(t, time.Second)
		failure := errors.New("sink unavailable")
		writes := 0
		sink := engineTestSink(func(event.Event) error {
			writes++
			return failure
		})
		stats, err := New(source, p, sink).Run(t.Context())
		checkStopped(t)
		if !errors.Is(err, failure) {
			t.Fatalf("Run error = %v, want %v", err, failure)
		}
		if writes != 1 || stats.InputEvents != 3 || stats.PublishedEvents != 0 || stats.Duration != time.Second {
			t.Errorf("writes = %d, stats %+v", writes, stats)
		}
		s := stats.Transformers[0]
		if s.OutputEvents != 3 || s.BufferedEvents != 0 || s.FlushErrors != 0 {
			t.Errorf("unexpected reorder stats: %+v", s)
		}
		if got := p.schedules[0].State(); got != schedule.Expired {
			t.Errorf("state = %v, want Expired", got)
		}
	})
}

func TestEngineScheduleSourceError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("source disconnected")
		input := &engineTestSource{ids: []string{"A"}, end: failure}
		source := interruptibleTestSource{next: func(ctx context.Context) (event.Event, error) {
			if input.reads == 1 {
				select {
				case <-time.After(100 * time.Millisecond):
				case <-ctx.Done():
					return event.Event{}, context.Cause(ctx)
				}
			}
			return input.Next(ctx)
		}}
		p := newEngineSchedulePipeline(t, time.Second)
		stats, err := New(source, p, engineTestSink(unexpectedEmit(t))).Run(t.Context())
		if !errors.Is(err, failure) {
			t.Fatalf("Run error = %v, want %v", err, failure)
		}
		checkScheduleAbort(t, p, stats, 100*time.Millisecond)
	})
}

func TestEngineScheduleEOFFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := &engineTestSource{ids: []string{"A", "B"}, end: io.EOF}
		p := newEngineSchedulePipeline(t, time.Hour)
		r := &conditionalReorderTest{p: p}
		engine := New(interruptibleTestSource{next: input.Next}, p, engineTestSink(r.emit))
		stats, err := engine.Run(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		checkReorderedIDs(t, r.ids, 2, "A", "B")
		if input.reads != 3 || stats.TerminationReason != SourceExhausted || stats.Duration != 0 ||
			stats.InputEvents != 2 || stats.PublishedEvents != 2 || stats.Transformers[0].BufferedEvents != 0 {
			t.Errorf("reads = %d, stats %+v", input.reads, stats)
		}
		if got := p.schedules[0].State(); got != schedule.Active {
			t.Errorf("state = %v, want Active", got)
		}
	})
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
