package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/matcher"
	"github.com/cucccumba/eventchaos/internal/schedule"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
)

func checkScheduleMetrics(t *testing.T, p *Pipeline, want ...TransformerStats) {
	t.Helper()
	if got := p.Stats(); !slices.Equal(got, want) {
		t.Errorf("stats = %+v, want %+v", got, want)
	}
}

func TestScheduleMetricsWithoutSchedule(t *testing.T) {
	p := NewPipeline(duplicateTestStage())
	checkPipelineOutput(t, p, []string{"A", "B"}, []string{"A", "A", "B", "B"})
	checkScheduleMetrics(t, p, TransformerStats{
		Name: "duplicate", InputEvents: 2, OutputEvents: 4,
	})
}

func TestScheduleMetricsBeforeInitialization(t *testing.T) {
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{MaxEvents: 5},
	})
	if err != nil {
		t.Fatal(err)
	}
	checkScheduleMetrics(t, p, TransformerStats{Name: "duplicate", Scheduled: true})
}

func TestScheduleMetricsPending(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{StartAfterEvents: 10},
	})
	checkPipelineOutput(t, p, []string{"A", "B", "C"}, []string{"A", "B", "C"})
	checkScheduleMetrics(t, p, TransformerStats{
		Name: "duplicate", Scheduled: true, ScheduleState: "pending",
		ScheduleSkippedEvents: 3,
	})
}

func TestScheduleMetricsActive(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{StartAfterEvents: 2, MaxEvents: 10},
	})
	checkPipelineOutput(t, p,
		[]string{"A", "B", "C", "D"},
		[]string{"A", "B", "C", "C", "D", "D"},
	)
	checkScheduleMetrics(t, p, TransformerStats{
		Name: "duplicate", Scheduled: true, ScheduleState: "active",
		ScheduleAllowedEvents: 2, ScheduleSkippedEvents: 2,
		InputEvents: 2, OutputEvents: 4,
	})
}

func TestScheduleMetricsExpired(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{StartAfterEvents: 2, MaxEvents: 2},
	})
	checkPipelineOutput(t, p,
		[]string{"A", "B", "C", "D", "E", "F"},
		[]string{"A", "B", "C", "C", "D", "D", "E", "F"},
	)
	checkScheduleMetrics(t, p, TransformerStats{
		Name: "duplicate", Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 2, ScheduleSkippedEvents: 4,
		InputEvents: 2, OutputEvents: 4,
	})
}

func TestScheduleMetricsIndependentSteps(t *testing.T) {
	p := newScheduledTestPipeline(t,
		PipelineStep{
			Transformer: duplicateTestStage(),
			Schedule:    &schedule.Config{MaxEvents: 2},
		},
		PipelineStep{
			Transformer: duplicateTestStage(),
			Schedule:    &schedule.Config{StartAfterEvents: 3, MaxEvents: 2},
		},
	)
	checkPipelineOutput(t, p,
		[]string{"A", "B", "C", "D"},
		[]string{"A", "A", "B", "B", "B", "C", "C", "D"},
	)
	checkScheduleMetrics(t, p,
		TransformerStats{
			Name: "duplicate", Scheduled: true, ScheduleState: "expired",
			ScheduleAllowedEvents: 2, ScheduleSkippedEvents: 2,
			InputEvents: 2, OutputEvents: 4,
		},
		TransformerStats{
			Name: "duplicate", Scheduled: true, ScheduleState: "expired",
			ScheduleAllowedEvents: 2, ScheduleSkippedEvents: 4,
			InputEvents: 2, OutputEvents: 4,
		},
	)
}

func TestScheduleMetricsTimedExpiration(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{Duration: time.Minute},
	})
	want := TransformerStats{Name: "duplicate", Scheduled: true, ScheduleState: "expired"}
	checkScheduleMetrics(t, p, want)
	if err := p.FlushDue(t.Context(), startedAt.Add(time.Minute), unexpectedEmit(t)); err != nil {
		t.Fatal(err)
	}
	want.ScheduleState = "expired"
	checkScheduleMetrics(t, p, want)
}

func TestScheduleMetricsSnapshot(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{MaxEvents: 1},
	})
	before := p.Stats()
	checkPipelineOutput(t, p, []string{"A"}, []string{"A", "A"})
	after := p.Stats()

	initial := TransformerStats{Name: "duplicate", Scheduled: true, ScheduleState: "active"}
	if before[0] != initial {
		t.Errorf("previous snapshot changed: %+v", before)
	}
	want := TransformerStats{
		Name: "duplicate", Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 1, InputEvents: 1, OutputEvents: 2,
	}
	if after[0] != want {
		t.Errorf("current snapshot = %+v, want %+v", after[0], want)
	}
	after[0].ScheduleState = "modified"
	after[0].ScheduleAllowedEvents = 999
	checkScheduleMetrics(t, p, want)
}

func TestScheduleMetricsDoNotAdvanceSchedule(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{StartAfter: time.Second, Duration: time.Second},
	})
	// The window is already in the past, but reading stats must not advance it.
	for range 3 {
		checkScheduleMetrics(t, p, TransformerStats{
			Name: "duplicate", Scheduled: true, ScheduleState: "expired",
		})
	}
	if got := p.schedules[0].State(); got != schedule.Pending {
		t.Errorf("Stats changed schedule state to %v", got)
	}
}

func TestPipelineNextFlushAtScheduleOnly(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{},
		Schedule:    &schedule.Config{Duration: 30 * time.Second},
	})
	checkNextFlushAt(t, p, startedAt.Add(30*time.Second), true)
}

func TestPipelineNextFlushAtScheduleBeforeTransformer(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: &pipelineTestTimedStage{deadline: startedAt.Add(60 * time.Second), active: true},
		Schedule:    &schedule.Config{Duration: 30 * time.Second},
	})
	checkNextFlushAt(t, p, startedAt.Add(30*time.Second), true)
}

func TestPipelineNextFlushAtTransformerBeforeSchedule(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: &pipelineTestTimedStage{deadline: startedAt.Add(10 * time.Second), active: true},
		Schedule:    &schedule.Config{Duration: 30 * time.Second},
	})
	checkNextFlushAt(t, p, startedAt.Add(10*time.Second), true)
}

func TestPipelineNextFlushAtMultipleSchedules(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t,
		PipelineStep{Transformer: pipelineTestStage{}, Schedule: &schedule.Config{Duration: 30 * time.Second}},
		PipelineStep{Transformer: pipelineTestStage{}, Schedule: &schedule.Config{Duration: 10 * time.Second}},
		PipelineStep{Transformer: pipelineTestStage{}, Schedule: &schedule.Config{Duration: 20 * time.Second}},
	)
	checkNextFlushAt(t, p, startedAt.Add(10*time.Second), true)
}

func TestPipelineNextFlushAtDelayedSchedule(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{},
		Schedule:    &schedule.Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second},
	})
	checkNextFlushAt(t, p, startedAt.Add(40*time.Second), true)
}

func TestPipelineNextFlushAtEventBasedSchedule(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{},
		Schedule:    &schedule.Config{StartAfterEvents: 2, Duration: 30 * time.Second},
	})
	for i := 1; i <= 3; i++ {
		checkNextFlushAt(t, p, time.Time{}, false)
		if _, err := p.evaluateSchedule(0, startedAt.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	checkNextFlushAt(t, p, startedAt.Add(33*time.Second), true)
}

func TestPipelineNextFlushAtExpiredSchedule(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{},
		Schedule:    &schedule.Config{Duration: 30 * time.Second, MaxEvents: 1},
	})
	checkNextFlushAt(t, p, startedAt.Add(30*time.Second), true)
	checkScheduleDecision(t, p, time.Second, scheduleDecision{allowed: true, expiredNow: true})
	checkNextFlushAt(t, p, time.Time{}, false)
}

func TestPipelineNextFlushAtUnlimitedSchedule(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{},
		Schedule:    &schedule.Config{},
	})
	checkNextFlushAt(t, p, time.Time{}, false)
}

func TestPipelineNextFlushAtDoesNotAdvanceSchedule(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{},
		Schedule:    &schedule.Config{StartAfter: time.Second, Duration: time.Second},
	})
	for range 3 {
		checkNextFlushAt(t, p, startedAt.Add(2*time.Second), true)
		if got := p.schedules[0].State(); got != schedule.Pending {
			t.Fatalf("schedule state = %v, want Pending", got)
		}
	}
}

func TestAdvanceScheduleWithoutSchedules(t *testing.T) {
	p := NewPipeline(duplicateTestStage())
	if p.advanceSchedule(0, time.Now()) {
		t.Fatal("unexpected schedule expiration")
	}
}

func TestAdvanceScheduleWithoutStepSchedule(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
	})
	if p.advanceSchedule(0, time.Now()) {
		t.Fatal("unexpected schedule expiration")
	}
}

func checkAdvanceSchedule(t *testing.T, p *Pipeline, offset time.Duration, wantExpiredNow bool, wantState schedule.State) {
	t.Helper()
	now := time.Unix(1000, 0).Add(offset)
	if got := p.advanceSchedule(0, now); got != wantExpiredNow {
		t.Errorf("advanceSchedule at %v = %t, want %t", offset, got, wantExpiredNow)
	}
	if got := p.schedules[0].State(); got != wantState {
		t.Errorf("schedule state at %v = %v, want %v", offset, got, wantState)
	}
}

func TestAdvanceScheduleDuration(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{Duration: 10 * time.Second},
	})
	checkAdvanceSchedule(t, p, 0, false, schedule.Active)
	checkAdvanceSchedule(t, p, 9*time.Second, false, schedule.Active)
	checkAdvanceSchedule(t, p, 10*time.Second, true, schedule.Expired)
	checkAdvanceSchedule(t, p, 11*time.Second, false, schedule.Expired)
}

func TestAdvanceScheduleDelayedStart(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{StartAfter: 10 * time.Second, Duration: 20 * time.Second},
	})
	checkAdvanceSchedule(t, p, 0, false, schedule.Pending)
	checkAdvanceSchedule(t, p, 10*time.Second, false, schedule.Active)
	checkAdvanceSchedule(t, p, 20*time.Second, false, schedule.Active)
	checkAdvanceSchedule(t, p, 30*time.Second, true, schedule.Expired)
	checkAdvanceSchedule(t, p, 31*time.Second, false, schedule.Expired)
}

func TestAdvanceScheduleMissedWindow(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{StartAfter: 10 * time.Second, Duration: 20 * time.Second},
	})
	if got := p.schedules[0].State(); got != schedule.Pending {
		t.Fatalf("initial schedule state = %v, want Pending", got)
	}
	checkAdvanceSchedule(t, p, 40*time.Second, true, schedule.Expired)
	checkAdvanceSchedule(t, p, 40*time.Second, false, schedule.Expired)
}

func TestAdvanceScheduleDoesNotConsumeEvents(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{StartAfterEvents: 2, MaxEvents: 1},
	})
	for i := range 10 {
		checkAdvanceSchedule(t, p, time.Duration(i)*time.Second, false, schedule.Pending)
	}

	for i, want := range []scheduleDecision{
		{allowed: false},
		{allowed: false},
		{allowed: true, expiredNow: true},
	} {
		checkScheduleDecision(t, p, time.Duration(10+i)*time.Second, want)
	}
}

type flushCalls struct {
	full  int
	timed int
}

func newScheduledTimedStage(deadline time.Time) (*pipelineTestTimedStage, *flushCalls) {
	calls := &flushCalls{}
	stage := &pipelineTestTimedStage{deadline: deadline, active: true}
	stage.pipelineTestStage = pipelineTestStage{
		name: "timed",
		flush: func() ([]event.Event, error) {
			calls.full++
			stage.active = false
			return nil, nil
		},
	}
	stage.flushDue = func(time.Time) ([]event.Event, error) {
		calls.timed++
		stage.active = false
		return nil, nil
	}
	return stage, calls
}

func TestPipelineOverlappingDeadlines(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	tests := []struct {
		name             string
		scheduleDuration time.Duration
		transformerDelay time.Duration
		now              time.Duration
		wantCalls        flushCalls
		wantState        schedule.State
	}{
		{
			name:             "neither deadline reached",
			scheduleDuration: 30 * time.Second,
			transformerDelay: 10 * time.Second,
			now:              5 * time.Second,
			wantCalls:        flushCalls{},
			wantState:        schedule.Active,
		},
		{
			name:             "transformer deadline first",
			scheduleDuration: 30 * time.Second,
			transformerDelay: 10 * time.Second,
			now:              10 * time.Second,
			wantCalls:        flushCalls{timed: 1},
			wantState:        schedule.Active,
		},
		{
			name:             "schedule deadline first",
			scheduleDuration: 10 * time.Second,
			transformerDelay: 30 * time.Second,
			now:              10 * time.Second,
			wantCalls:        flushCalls{full: 1},
			wantState:        schedule.Expired,
		},
		{
			name:             "equal deadlines",
			scheduleDuration: 10 * time.Second,
			transformerDelay: 10 * time.Second,
			now:              10 * time.Second,
			wantCalls:        flushCalls{full: 1},
			wantState:        schedule.Expired,
		},
		{
			name:             "both overdue schedule first",
			scheduleDuration: 10 * time.Second,
			transformerDelay: 15 * time.Second,
			now:              20 * time.Second,
			wantCalls:        flushCalls{full: 1},
			wantState:        schedule.Expired,
		},
		{
			name:             "both overdue transformer first",
			scheduleDuration: 15 * time.Second,
			transformerDelay: 10 * time.Second,
			now:              20 * time.Second,
			wantCalls:        flushCalls{full: 1},
			wantState:        schedule.Expired,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stage, calls := newScheduledTimedStage(startedAt.Add(tt.transformerDelay))
			p := newScheduledTestPipeline(t, PipelineStep{
				Transformer: stage,
				Schedule:    &schedule.Config{Duration: tt.scheduleDuration},
			})
			now := startedAt.Add(tt.now)
			if err := p.FlushDue(t.Context(), now, unexpectedEmit(t)); err != nil {
				t.Fatal(err)
			}
			if *calls != tt.wantCalls {
				t.Errorf("flush calls = %+v, want %+v", *calls, tt.wantCalls)
			}
			if got := p.schedules[0].State(); got != tt.wantState {
				t.Errorf("schedule state = %v, want %v", got, tt.wantState)
			}
			if next, ok := p.NextFlushAt(); ok && !next.After(now) {
				t.Errorf("deadline %v still due after FlushDue(%v)", next, now)
			}
		})
	}
}

func TestPipelineScheduleDeadlineClearedAfterFlush(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	stage, calls := newScheduledTimedStage(startedAt.Add(30 * time.Second))
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: stage,
		Schedule:    &schedule.Config{Duration: 10 * time.Second},
	})
	checkNextFlushAt(t, p, startedAt.Add(10*time.Second), true)
	want := flushCalls{full: 1}
	for _, offset := range []time.Duration{10 * time.Second, 40 * time.Second} {
		if err := p.FlushDue(t.Context(), startedAt.Add(offset), unexpectedEmit(t)); err != nil {
			t.Fatal(err)
		}
		if *calls != want {
			t.Errorf("at %v: flush calls = %+v, want %+v", offset, *calls, want)
		}
		checkNextFlushAt(t, p, time.Time{}, false)
	}
}

func TestPipelineTimedFlushPreservesScheduleDeadline(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	transformerDeadline := startedAt.Add(10 * time.Second)
	scheduleDeadline := startedAt.Add(30 * time.Second)
	stage, calls := newScheduledTimedStage(transformerDeadline)
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: stage,
		Schedule:    &schedule.Config{Duration: 30 * time.Second},
	})
	for _, tt := range []struct {
		offset    time.Duration
		wantCalls flushCalls
		wantNext  time.Time
	}{
		{0, flushCalls{}, transformerDeadline},
		{10 * time.Second, flushCalls{timed: 1}, scheduleDeadline},
		{20 * time.Second, flushCalls{timed: 1}, scheduleDeadline},
		{30 * time.Second, flushCalls{full: 1, timed: 1}, time.Time{}},
		{40 * time.Second, flushCalls{full: 1, timed: 1}, time.Time{}},
	} {
		if err := p.FlushDue(t.Context(), startedAt.Add(tt.offset), unexpectedEmit(t)); err != nil {
			t.Fatal(err)
		}
		if *calls != tt.wantCalls {
			t.Errorf("at %v: flush calls = %+v, want %+v", tt.offset, *calls, tt.wantCalls)
		}
		checkNextFlushAt(t, p, tt.wantNext, !tt.wantNext.IsZero())
	}
}

func TestPipelineReorderDeadlineAfterTimedFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := NewPipelineWithSteps(PipelineStep{
			Transformer: testReorderWindow(t, 5, 500*time.Millisecond),
			Schedule:    &schedule.Config{Duration: 2 * time.Second},
		})
		if err != nil {
			t.Fatal(err)
		}
		initTestSchedules(t, p, time.Now())
		deadline := time.Now().Add(2 * time.Second)
		if err := p.Process(t.Context(), event.Event{ID: "A"}, unexpectedEmit(t)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		var emitted []string
		if err := p.FlushDue(t.Context(), time.Now(), func(e event.Event) error {
			emitted = append(emitted, e.ID)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(emitted, []string{"A"}) || p.schedules[0].State() != schedule.Active {
			t.Fatalf("after timed flush: emitted %v, state %v", emitted, p.schedules[0].State())
		}
		checkNextFlushAt(t, p, deadline, true)
		time.Sleep(1300 * time.Millisecond)
		if err := p.Process(t.Context(), event.Event{ID: "B"}, unexpectedEmit(t)); err != nil {
			t.Fatal(err)
		}
		checkNextFlushAt(t, p, deadline, true)
	})
}

func TestPipelineStaggeredReorderSchedules(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := NewPipelineWithSteps(
			PipelineStep{Transformer: newReorderWindow(t, 5), Schedule: &schedule.Config{Duration: 500 * time.Millisecond}},
			PipelineStep{Transformer: newReorderWindow(t, 5), Schedule: &schedule.Config{Duration: time.Second}},
		)
		if err != nil {
			t.Fatal(err)
		}
		initTestSchedules(t, p, time.Now())
		if err := p.Process(t.Context(), event.Event{ID: "A"}, unexpectedEmit(t)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		if err := p.FlushDue(t.Context(), time.Now(), unexpectedEmit(t)); err != nil {
			t.Fatal(err)
		}
		stages := p.Stats()
		if stages[0].BufferedEvents != 0 || stages[1].BufferedEvents != 1 {
			t.Errorf("at 500ms: stages = %+v", stages)
		}
		checkNextFlushAt(t, p, time.Now().Add(500*time.Millisecond), true)
	})
}

func TestPipelineMultipleDueStages(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	stages := []struct {
		scheduleDuration time.Duration
		transformerDelay time.Duration
		wantCalls        flushCalls
		wantState        schedule.State
	}{
		{10 * time.Second, 30 * time.Second, flushCalls{full: 1}, schedule.Expired},
		{30 * time.Second, 10 * time.Second, flushCalls{timed: 1}, schedule.Active},
		{10 * time.Second, 10 * time.Second, flushCalls{full: 1}, schedule.Expired},
		{40 * time.Second, 50 * time.Second, flushCalls{}, schedule.Active},
	}
	steps := make([]PipelineStep, len(stages))
	calls := make([]*flushCalls, len(stages))
	for i, s := range stages {
		steps[i].Transformer, calls[i] = newScheduledTimedStage(startedAt.Add(s.transformerDelay))
		steps[i].Schedule = &schedule.Config{Duration: s.scheduleDuration}
	}
	p := newScheduledTestPipeline(t, steps...)
	if err := p.FlushDue(t.Context(), startedAt.Add(10*time.Second), unexpectedEmit(t)); err != nil {
		t.Fatal(err)
	}
	for i, s := range stages {
		if *calls[i] != s.wantCalls {
			t.Errorf("stage %d: flush calls = %+v, want %+v", i, *calls[i], s.wantCalls)
		}
		if got := p.schedules[i].State(); got != s.wantState {
			t.Errorf("stage %d: schedule state = %v, want %v", i, got, s.wantState)
		}
	}
	checkNextFlushAt(t, p, startedAt.Add(30*time.Second), true)
}

func TestScheduledReorderClearsOverdueDeadline(t *testing.T) {
	window, err := reorder.NewWithFlushTimeout(5, 42, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := window.Apply(t.Context(), event.Event{ID: "A"}); err != nil {
		t.Fatal(err)
	}
	deadline, ok := window.NextFlushAt()
	if !ok {
		t.Fatal("expected active reorder deadline")
	}
	// Anchor the schedule to the actual buffer deadline so both are overdue without waiting.
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: window,
		Schedule:    &schedule.Config{Duration: 15 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	initTestSchedules(t, p, deadline.Add(-10*time.Second))
	checkNextFlushAt(t, p, deadline, true)
	r := &conditionalReorderTest{p: p}
	now := deadline.Add(10 * time.Second)
	if err := p.FlushDue(t.Context(), now, r.emit); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.ids, []string{"A"}) {
		t.Fatalf("emitted %v, want [A]", r.ids)
	}
	if _, ok := window.NextFlushAt(); ok {
		t.Fatal("reorder deadline still active after schedule flush")
	}
	checkNextFlushAt(t, p, time.Time{}, false)
	if err := p.FlushDue(t.Context(), now, unexpectedEmit(t)); err != nil {
		t.Fatal(err)
	}
}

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

func newDurationReorderTest(t *testing.T, m matcher.EventMatcher, downstream ...PipelineStep) (*conditionalReorderTest, time.Time) {
	t.Helper()
	steps := []PipelineStep{{
		Transformer: newReorderWindow(t, 5),
		Matcher:     m,
		Schedule:    &schedule.Config{Duration: time.Hour},
	}}
	p, err := NewPipelineWithSteps(append(steps, downstream...)...)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Now()
	initTestSchedules(t, p, startedAt)
	return &conditionalReorderTest{p: p}, startedAt
}

func TestScheduledReorderFlushDue(t *testing.T) {
	r, startedAt := newDurationReorderTest(t, nil)
	r.process(t, "", "A", "B", "C")
	if len(r.ids) != 0 {
		t.Fatalf("unexpected output before deadline: %v", r.ids)
	}
	if got := r.p.Stats()[0].BufferedEvents; got != 3 {
		t.Fatalf("buffered events = %d, want 3", got)
	}

	deadline := startedAt.Add(time.Hour)
	checkNextFlushAt(t, r.p, deadline, true)
	if err := r.p.FlushDue(t.Context(), deadline, r.emit); err != nil {
		t.Fatal(err)
	}
	checkReorderedIDs(t, r.ids, 3, "A", "B", "C")
	checkNextFlushAt(t, r.p, time.Time{}, false)
	if got := r.p.schedules[0].State(); got != schedule.Expired {
		t.Errorf("state = %v, want Expired", got)
	}
	stats := r.p.Stats()[0]
	if stats.InputEvents != 3 || stats.OutputEvents != 3 || stats.BufferedEvents != 0 {
		t.Errorf("unexpected reorder stats: %+v", stats)
	}
}

func TestScheduledReorderFlushDueBeforeDeadline(t *testing.T) {
	r, startedAt := newDurationReorderTest(t, nil)
	r.process(t, "", "A", "B", "C")
	deadline := startedAt.Add(time.Hour)
	if err := r.p.FlushDue(t.Context(), deadline.Add(-time.Nanosecond), r.emit); err != nil {
		t.Fatal(err)
	}
	if len(r.ids) != 0 {
		t.Errorf("unexpected output before deadline: %v", r.ids)
	}
	if got := r.p.schedules[0].State(); got != schedule.Active {
		t.Errorf("state = %v, want Active", got)
	}
	stats := r.p.Stats()[0]
	if stats.InputEvents != 3 || stats.OutputEvents != 0 || stats.BufferedEvents != 3 {
		t.Errorf("unexpected stats before deadline: %+v", stats)
	}
	checkNextFlushAt(t, r.p, deadline, true)
}

func TestScheduledReorderFlushDueOnlyOnce(t *testing.T) {
	r, startedAt := newDurationReorderTest(t, nil)
	r.process(t, "", "A", "B", "C")
	for _, offset := range []time.Duration{time.Hour, time.Hour, 2 * time.Hour, 3 * time.Hour} {
		if err := r.p.FlushDue(t.Context(), startedAt.Add(offset), r.emit); err != nil {
			t.Fatal(err)
		}
		checkReorderedIDs(t, r.ids, 3, "A", "B", "C")
	}
	if err := r.p.Flush(t.Context(), r.emit); err != nil {
		t.Fatal(err)
	}
	checkReorderedIDs(t, r.ids, 3, "A", "B", "C")
	if got := r.p.Stats()[0].OutputEvents; got != 3 {
		t.Errorf("output events = %d, want 3", got)
	}
}

func TestScheduledReorderFlushDueDownstream(t *testing.T) {
	r, startedAt := newDurationReorderTest(t, nil, PipelineStep{Transformer: duplicateTestStage()})
	r.process(t, "", "A", "B", "C")
	if len(r.ids) != 0 {
		t.Fatalf("unexpected output before deadline: %v", r.ids)
	}
	if err := r.p.FlushDue(t.Context(), startedAt.Add(time.Hour), r.emit); err != nil {
		t.Fatal(err)
	}
	checkReorderedIDs(t, r.ids, 6, "A", "A", "B", "B", "C", "C")
	for i := 0; i < len(r.ids); i += 2 {
		if r.ids[i] != r.ids[i+1] {
			t.Fatalf("expected adjacent duplicates, got %v", r.ids)
		}
	}
	stats := r.p.Stats()
	for i, wantOutput := range []uint64{3, 6} {
		stage := stats[i]
		if stage.InputEvents != 3 || stage.OutputEvents != wantOutput ||
			stage.BufferedEvents != 0 || stage.FlushErrors != 0 {
			t.Errorf("unexpected stage %d stats: %+v", i, stage)
		}
	}
}

func TestScheduledReorderFlushDueWithMatcher(t *testing.T) {
	r, startedAt := newDurationReorderTest(t, matcher.KeyMatcher{
		Matcher: matcher.ExactMatcher{Expected: []byte("match")},
	})
	r.process(t, "match", "A")
	r.process(t, "other", "X")
	r.process(t, "match", "B")
	r.process(t, "other", "Y")
	if !slices.Equal(r.ids, []string{"X", "Y"}) {
		t.Fatalf("before deadline: emitted %v, want [X Y]", r.ids)
	}
	if got := r.p.Stats()[0].BufferedEvents; got != 2 {
		t.Fatalf("buffered events = %d, want 2", got)
	}
	if err := r.p.FlushDue(t.Context(), startedAt.Add(time.Hour), r.emit); err != nil {
		t.Fatal(err)
	}
	if len(r.ids) != 4 || !slices.Equal(r.ids[:2], []string{"X", "Y"}) {
		t.Fatalf("expected X Y followed by two flushed events, got %v", r.ids)
	}
	checkReorderedIDs(t, r.ids[2:], 2, "A", "B")
	stats := r.p.Stats()[0]
	if stats.MatchedEvents != 2 || stats.SkippedEvents != 2 ||
		stats.InputEvents != 2 || stats.OutputEvents != 2 || stats.BufferedEvents != 0 {
		t.Errorf("unexpected conditional reorder stats: %+v", stats)
	}
}

func TestScheduledReorderFlushDueEventStart(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: newReorderWindow(t, 5),
		Schedule:    &schedule.Config{StartAfterEvents: 2, Duration: time.Hour},
	})
	r := &conditionalReorderTest{p: p}
	r.process(t, "", "A", "B")
	checkNextFlushAt(t, p, time.Time{}, false)
	r.process(t, "", "C", "D")
	if !slices.Equal(r.ids, []string{"A", "B"}) {
		t.Fatalf("before deadline: emitted %v, want [A B]", r.ids)
	}
	deadline, ok := p.NextFlushAt()
	if !ok {
		t.Fatal("expected schedule deadline after activation")
	}
	if err := p.FlushDue(t.Context(), deadline, r.emit); err != nil {
		t.Fatal(err)
	}
	if len(r.ids) != 4 || !slices.Equal(r.ids[:2], []string{"A", "B"}) {
		t.Fatalf("expected A B followed by two flushed events, got %v", r.ids)
	}
	checkReorderedIDs(t, r.ids[2:], 2, "C", "D")
	checkNextFlushAt(t, p, time.Time{}, false)
	if got := p.schedules[0].State(); got != schedule.Expired {
		t.Errorf("state = %v, want Expired", got)
	}
	stats := p.Stats()[0]
	if stats.InputEvents != 2 || stats.OutputEvents != 2 || stats.BufferedEvents != 0 {
		t.Errorf("unexpected reorder stats: %+v", stats)
	}
}

func TestScheduledFlushDueWithoutEvents(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: newReorderWindow(t, 5),
		Schedule:    &schedule.Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second},
	})
	deadline := time.Unix(1000, 0).Add(40 * time.Second)
	if got := p.schedules[0].State(); got != schedule.Pending {
		t.Fatalf("initial state = %v, want Pending", got)
	}
	checkNextFlushAt(t, p, deadline, true)
	if err := p.FlushDue(t.Context(), deadline, unexpectedEmit(t)); err != nil {
		t.Fatal(err)
	}
	if got := p.schedules[0].State(); got != schedule.Expired {
		t.Errorf("state = %v, want Expired", got)
	}
	want := TransformerStats{Name: "reorder", Scheduled: true, ScheduleState: "expired"}
	if got := p.Stats()[0]; got != want {
		t.Errorf("expected zero counters, got %+v", got)
	}
	checkNextFlushAt(t, p, time.Time{}, false)
}

func TestScheduledFlushDueError(t *testing.T) {
	failure := errors.New("scheduled flush failed")
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: bufferedTestStage(nil, failure),
		Schedule:    &schedule.Config{Duration: time.Minute},
	})
	deadline := time.Unix(1000, 0).Add(time.Minute)
	err := p.FlushDue(t.Context(), deadline, unexpectedEmit(t))
	checkScheduledFailure(t, p, err, failure, TransformerStats{
		Name: "buffered", FlushErrors: 1,
		Scheduled: true, ScheduleState: "expired",
	})
	checkNextFlushAt(t, p, time.Time{}, false)
}

func TestScheduledFlushDueCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	failure := errors.New("shutdown requested")
	cancel(failure)
	stage := pipelineTestStage{
		name: "cancelled",
		flush: func() ([]event.Event, error) {
			t.Fatal("Flush called after cancellation")
			return nil, nil
		},
	}
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: stage,
		Schedule:    &schedule.Config{Duration: time.Minute},
	})
	deadline := time.Unix(1000, 0).Add(time.Minute)
	if err := p.FlushDue(ctx, deadline, unexpectedEmit(t)); !errors.Is(err, failure) {
		t.Fatalf("FlushDue error = %v, want %v", err, failure)
	}
	if got := p.Stats()[0].FlushErrors; got != 0 {
		t.Errorf("flush errors = %d, want 0", got)
	}
	if got := p.schedules[0].State(); got != schedule.Active {
		t.Errorf("state = %v, want Active", got)
	}
	checkNextFlushAt(t, p, deadline, true)
}

func unexpectedEmit(t *testing.T) func(event.Event) error {
	return func(e event.Event) error {
		t.Fatalf("unexpected emission of event %q", e.ID)
		return nil
	}
}

func checkScheduledFailure(t *testing.T, p *Pipeline, err, failure error, want ...TransformerStats) {
	t.Helper()
	if !errors.Is(err, failure) {
		t.Fatalf("pipeline error = %v, want %v", err, failure)
	}
	if got := p.schedules[0].State(); got != schedule.Expired {
		t.Errorf("schedule state = %v, want Expired", got)
	}
	if got := p.Stats(); !slices.Equal(got, want) {
		t.Errorf("stats = %+v, want %+v", got, want)
	}
}

func bufferedTestStage(events []event.Event, flushErr error) pipelineTestStage {
	return pipelineTestStage{
		name: "buffered",
		apply: func(event.Event) ([]event.Event, error) {
			return nil, nil
		},
		flush: func() ([]event.Event, error) {
			return events, flushErr
		},
	}
}

func TestScheduledApplyErrorPreventsFlush(t *testing.T) {
	failure := errors.New("apply failed")
	stage := pipelineTestStage{
		name: "failing",
		apply: func(event.Event) ([]event.Event, error) {
			return nil, failure
		},
		flush: func() ([]event.Event, error) {
			t.Fatal("Flush called after Apply failure")
			return nil, nil
		},
	}
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: stage,
		Schedule:    &schedule.Config{MaxEvents: 1},
	})
	err := p.Process(t.Context(), event.Event{ID: "A"}, unexpectedEmit(t))
	checkScheduledFailure(t, p, err, failure,
		TransformerStats{
			Name:                  "failing",
			InputEvents:           1,
			ApplyErrors:           1,
			Scheduled:             true,
			ScheduleState:         "expired",
			ScheduleAllowedEvents: 1,
		},
	)
}

func TestScheduledFlushError(t *testing.T) {
	failure := errors.New("flush failed")
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: bufferedTestStage(nil, failure),
		Schedule:    &schedule.Config{MaxEvents: 1},
	})
	err := p.Process(t.Context(), event.Event{ID: "A"}, unexpectedEmit(t))
	checkScheduledFailure(t, p, err, failure,
		TransformerStats{
			Name: "buffered", InputEvents: 1, FlushErrors: 1,
			Scheduled: true, ScheduleState: "expired", ScheduleAllowedEvents: 1,
		},
	)
	if !strings.Contains(err.Error(), "flush transformer 0 (buffered)") {
		t.Errorf("missing flush stage index or name in %q", err)
	}
}

func TestScheduledFlushErrorPreventsBypass(t *testing.T) {
	failure := errors.New("flush failed")
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: bufferedTestStage(nil, failure),
		Matcher:     matcher.KeyMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("match")}},
		Schedule:    &schedule.Config{MaxEvents: 2},
	})
	emit := unexpectedEmit(t)
	if err := p.Process(t.Context(), event.Event{ID: "A", Key: []byte("match")}, emit); err != nil {
		t.Fatal(err)
	}
	err := p.Process(t.Context(), event.Event{ID: "X", Key: []byte("other")}, emit)
	checkScheduledFailure(t, p, err, failure, TransformerStats{
		Name: "buffered", Conditional: true, MatchedEvents: 1, SkippedEvents: 1,
		InputEvents: 1, FlushErrors: 1,
		Scheduled: true, ScheduleState: "expired", ScheduleAllowedEvents: 2,
	})
}

func TestScheduledFlushEmitError(t *testing.T) {
	failure := errors.New("emit failed")
	events := []event.Event{{ID: "A"}, {ID: "B"}, {ID: "C"}}
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: bufferedTestStage(events, nil),
		Schedule:    &schedule.Config{MaxEvents: 1},
	})
	calls := 0
	err := p.Process(t.Context(), event.Event{ID: "input"}, func(e event.Event) error {
		calls++
		if e.ID != "A" {
			t.Errorf("emit received %q, want A", e.ID)
		}
		return failure
	})
	if calls != 1 {
		t.Errorf("emit called %d times, want 1", calls)
	}
	checkScheduledFailure(t, p, err, failure,
		TransformerStats{
			Name: "buffered", InputEvents: 1, OutputEvents: 3,
			Scheduled: true, ScheduleState: "expired", ScheduleAllowedEvents: 1,
		},
	)
}

func TestScheduledFlushDownstreamError(t *testing.T) {
	failure := errors.New("downstream apply failed")
	events := []event.Event{{ID: "A"}, {ID: "B"}, {ID: "C"}}
	calls := 0
	downstream := pipelineTestStage{
		name: "failing",
		apply: func(e event.Event) ([]event.Event, error) {
			calls++
			if e.ID != "A" {
				t.Errorf("downstream received %q, want A", e.ID)
			}
			return nil, failure
		},
	}
	p := newScheduledTestPipeline(t,
		PipelineStep{Transformer: bufferedTestStage(events, nil), Schedule: &schedule.Config{MaxEvents: 1}},
		PipelineStep{Transformer: downstream},
	)
	err := p.Process(t.Context(), event.Event{ID: "input"}, unexpectedEmit(t))
	if calls != 1 {
		t.Errorf("downstream Apply called %d times, want 1", calls)
	}
	checkScheduledFailure(t, p, err, failure,
		TransformerStats{
			Name: "buffered", InputEvents: 1, OutputEvents: 3,
			Scheduled: true, ScheduleState: "expired", ScheduleAllowedEvents: 1,
		},
		TransformerStats{Name: "failing", InputEvents: 1, ApplyErrors: 1},
	)
}

func TestScheduledFlushCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	failure := errors.New("processing cancelled")
	stage := pipelineTestStage{
		name: "cancelling",
		apply: func(event.Event) ([]event.Event, error) {
			cancel(failure)
			return nil, nil
		},
		flush: func() ([]event.Event, error) {
			t.Fatal("Flush called after cancellation")
			return nil, nil
		},
	}
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: stage,
		Schedule:    &schedule.Config{MaxEvents: 1},
	})
	err := p.Process(ctx, event.Event{ID: "A"}, unexpectedEmit(t))
	checkScheduledFailure(t, p, err, failure,
		TransformerStats{
			Name: "cancelling", InputEvents: 1,
			Scheduled: true, ScheduleState: "expired", ScheduleAllowedEvents: 1,
		},
	)
}

func TestScheduledDownstreamErrorPreventsFlush(t *testing.T) {
	failure := errors.New("downstream apply failed")
	first := pipelineTestStage{
		name: "first",
		apply: func(e event.Event) ([]event.Event, error) {
			return []event.Event{e}, nil
		},
		flush: func() ([]event.Event, error) {
			t.Fatal("Flush called after downstream failure")
			return nil, nil
		},
	}
	downstream := pipelineTestStage{
		name: "failing",
		apply: func(event.Event) ([]event.Event, error) {
			return nil, failure
		},
	}
	p := newScheduledTestPipeline(t,
		PipelineStep{Transformer: first, Schedule: &schedule.Config{MaxEvents: 1}},
		PipelineStep{Transformer: downstream},
	)
	err := p.Process(t.Context(), event.Event{ID: "A"}, unexpectedEmit(t))
	checkScheduledFailure(t, p, err, failure,
		TransformerStats{
			Name: "first", InputEvents: 1, OutputEvents: 1,
			Scheduled: true, ScheduleState: "expired", ScheduleAllowedEvents: 1,
		},
		TransformerStats{Name: "failing", InputEvents: 1, ApplyErrors: 1},
	)
}
