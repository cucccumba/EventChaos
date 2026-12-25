package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/matcher"
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/schedule"
	"github.com/cucccumba/eventchaos/internal/transform/drop"
	"github.com/cucccumba/eventchaos/internal/transform/duplicate"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
	"github.com/cucccumba/eventchaos/internal/transform/sync_delay"
)

type pipelineTestStage struct {
	name     string
	counters *metrics.TransformerMetrics
	apply    func(event.Event) ([]event.Event, error)
	flush    func() ([]event.Event, error)
}

func (s pipelineTestStage) Name() string { return s.name }

func (s pipelineTestStage) Metrics() metrics.TransformerMetrics {
	if s.counters == nil {
		return metrics.TransformerMetrics{}
	}
	return *s.counters
}

func (s pipelineTestStage) Apply(_ context.Context, e event.Event) ([]event.Event, error) {
	return s.apply(e)
}

func (s pipelineTestStage) Flush(context.Context) ([]event.Event, error) {
	if s.flush == nil {
		return nil, nil
	}
	return s.flush()
}

func TestEmptyPipeline(t *testing.T) {
	p, err := NewPipelineWithSteps()
	if err != nil {
		t.Fatal(err)
	}
	t.Run("transformers", func(t *testing.T) { checkEmptyPipeline(t, NewPipeline()) })
	t.Run("steps", func(t *testing.T) { checkEmptyPipeline(t, p) })
}

func checkEmptyPipeline(t *testing.T, p *Pipeline) {
	t.Helper()
	input := event.Event{ID: "input", Payload: []byte("data")}
	calls := 0
	emit := func(got event.Event) error {
		calls++
		if !got.Equal(input) {
			t.Errorf("emitted %+v, want %+v", got, input)
		}
		return nil
	}
	if err := p.Process(t.Context(), input, emit); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(t.Context(), emit); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || len(p.Stats()) != 0 {
		t.Fatalf("got %d emissions and stats %+v", calls, p.Stats())
	}
}

func TestNewPipelineWithStepsValidation(t *testing.T) {
	stage := pipelineTestStage{name: "valid"}
	for _, tc := range []struct {
		name string
		step PipelineStep
		want string
	}{
		{"nil transformer", PipelineStep{}, "transformer must not be nil"},
		{"invalid matcher", PipelineStep{Transformer: stage, Matcher: matcher.KeyMatcher{}}, "payload matcher must not be nil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := NewPipelineWithSteps(PipelineStep{Transformer: stage}, tc.step)
			if p != nil || err == nil || !strings.Contains(err.Error(), "step 1: "+tc.want) {
				t.Fatalf("got pipeline %v, error %v, want step 1 error containing %q", p, err, tc.want)
			}
		})
	}
}

func TestNewPipelineWithValidSchedule(t *testing.T) {
	cfg := schedule.Config{StartAfter: time.Second, Duration: time.Minute, MaxEvents: 10}
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: pipelineTestStage{name: "scheduled"},
		Schedule:    &cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := p.steps[0].Schedule; got == nil || *got != cfg {
		t.Errorf("schedule = %+v, want %+v", got, cfg)
	}
}

func TestNewPipelineWithInvalidSchedule(t *testing.T) {
	stage := pipelineTestStage{name: "scheduled"}
	p, err := NewPipelineWithSteps(
		PipelineStep{Transformer: stage},
		PipelineStep{
			Transformer: stage,
			Schedule:    &schedule.Config{StartAfter: time.Second, StartAfterEvents: 1},
		},
	)
	const want = "step 1: schedule: start_after and start_after_events are mutually exclusive"
	if p != nil || err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("got pipeline %v, error %v, want nil pipeline and error containing %q", p, err, want)
	}
}

func TestNewPipelineWithEmptySchedule(t *testing.T) {
	stage := pipelineTestStage{name: "unlimited"}
	p, err := NewPipelineWithSteps(
		PipelineStep{Transformer: stage},
		PipelineStep{Transformer: stage, Schedule: &schedule.Config{}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.steps[0].Schedule; got != nil {
		t.Errorf("omitted schedule = %+v, want nil", got)
	}
	if got := p.steps[1].Schedule; got == nil || *got != (schedule.Config{}) {
		t.Errorf("explicit empty schedule = %+v, want empty config", got)
	}
}

func TestNewPipelineWithMatcherAndSchedule(t *testing.T) {
	cfg := schedule.Config{MaxEvents: 5}
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: pipelineTestStage{name: "conditional"},
		Matcher:     matcher.KeyMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("match")}},
		Schedule:    &cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	step := p.steps[0]
	if step.Matcher == nil || !step.Matcher.Match(event.Event{Key: []byte("match")}) {
		t.Error("pipeline did not retain the key matcher")
	}
	if step.Schedule == nil || *step.Schedule != cfg {
		t.Errorf("schedule = %+v, want %+v", step.Schedule, cfg)
	}
}

func TestPipelineCopiesScheduleConfig(t *testing.T) {
	cfg := schedule.Config{StartAfterEvents: 2, MaxEvents: 5, Duration: time.Minute}
	want := cfg
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: pipelineTestStage{name: "scheduled"},
		Schedule:    &cfg,
	})
	if err != nil {
		t.Fatal(err)
	}

	cfg = schedule.Config{StartAfter: time.Second, MaxEvents: 1, Duration: time.Hour}
	if got := p.steps[0].Schedule; got == nil || *got != want {
		t.Errorf("schedule after changing original config = %+v, want %+v", got, want)
	}
}

func initTestSchedules(t *testing.T, p *Pipeline, startedAt time.Time) {
	t.Helper()
	if err := p.initSchedules(startedAt); err != nil {
		t.Fatal(err)
	}
}

func TestPipelineInitSchedules(t *testing.T) {
	steps := []PipelineStep{
		{
			Transformer: pipelineTestStage{name: "first"},
			Schedule:    &schedule.Config{StartAfterEvents: 10},
		},
		{Transformer: pipelineTestStage{name: "second"}},
		{
			Transformer: pipelineTestStage{name: "third"},
			Schedule:    &schedule.Config{Duration: time.Minute},
		},
	}
	p, err := NewPipelineWithSteps(steps...)
	if err != nil {
		t.Fatal(err)
	}
	initTestSchedules(t, p, time.Unix(1000, 0))
	if len(p.schedules) != 3 || p.schedules[0] == nil || p.schedules[1] != nil || p.schedules[2] == nil {
		t.Fatalf("expected schedules only for first and third steps, got %v", p.schedules)
	}
	if got := p.schedules[0].State(); got != schedule.Pending {
		t.Errorf("first state = %v, want Pending", got)
	}
	if got := p.schedules[2].State(); got != schedule.Active {
		t.Errorf("third state = %v, want Active", got)
	}
}

func TestPipelineSchedulesShareStartTime(t *testing.T) {
	p, err := NewPipelineWithSteps(
		PipelineStep{
			Transformer: pipelineTestStage{name: "first"},
			Schedule:    &schedule.Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second},
		},
		PipelineStep{
			Transformer: pipelineTestStage{name: "second"},
			Schedule:    &schedule.Config{StartAfter: 20 * time.Second, Duration: time.Minute},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Unix(1000, 0)
	initTestSchedules(t, p, startedAt)
	for i, offset := range []time.Duration{40 * time.Second, 80 * time.Second} {
		want := startedAt.Add(offset)
		if got, ok := p.schedules[i].ExpiresAt(); !ok || !got.Equal(want) {
			t.Errorf("step %d: ExpiresAt() = (%v, %t), want (%v, true)", i, got, ok, want)
		}
	}
}

func TestPipelineSchedulesAreIndependent(t *testing.T) {
	cfg := &schedule.Config{MaxEvents: 1}
	p, err := NewPipelineWithSteps(
		PipelineStep{Transformer: pipelineTestStage{name: "first"}, Schedule: cfg},
		PipelineStep{Transformer: pipelineTestStage{name: "second"}, Schedule: cfg},
	)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Unix(1000, 0)
	initTestSchedules(t, p, startedAt)
	if !p.schedules[0].AllowEvent(startedAt) {
		t.Fatal("first schedule rejected its first event")
	}
	if got := p.schedules[0].State(); got != schedule.Expired {
		t.Errorf("first state = %v, want Expired", got)
	}
	if got := p.schedules[1].State(); got != schedule.Active {
		t.Errorf("second state = %v, want Active", got)
	}
}

func TestPipelineReinitializesSchedules(t *testing.T) {
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: pipelineTestStage{name: "first"},
		Schedule:    &schedule.Config{MaxEvents: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Unix(1000, 0)
	for run, start := range []time.Time{startedAt, startedAt.Add(time.Minute)} {
		initTestSchedules(t, p, start)
		s := p.schedules[0]
		if got := s.State(); got != schedule.Active {
			t.Fatalf("run %d: initial state = %v, want Active", run+1, got)
		}
		if !s.AllowEvent(start) {
			t.Fatalf("run %d: first event rejected", run+1)
		}
		if got := s.State(); got != schedule.Expired {
			t.Fatalf("run %d: state after event = %v, want Expired", run+1, got)
		}
	}
}

func TestPipelineInitSchedulesWithoutSchedules(t *testing.T) {
	p := NewPipeline(
		pipelineTestStage{name: "first"},
		pipelineTestStage{name: "second"},
	)
	initTestSchedules(t, p, time.Unix(1000, 0))
	if len(p.schedules) != 2 || p.schedules[0] != nil || p.schedules[1] != nil {
		t.Fatalf("expected two nil schedules, got %v", p.schedules)
	}
}

func newScheduledTestPipeline(t *testing.T, steps ...PipelineStep) *Pipeline {
	t.Helper()
	p, err := NewPipelineWithSteps(steps...)
	if err != nil {
		t.Fatal(err)
	}
	initTestSchedules(t, p, time.Unix(1000, 0))
	return p
}

func checkScheduleDecision(t *testing.T, p *Pipeline, offset time.Duration, want scheduleDecision) {
	t.Helper()
	got, err := p.evaluateSchedule(0, time.Unix(1000, 0).Add(offset))
	if err != nil {
		t.Fatalf("evaluateSchedule at %v: %v", offset, err)
	}
	if got != want {
		t.Errorf("evaluateSchedule at %v = %+v, want %+v", offset, got, want)
	}
}

func TestEvaluateScheduleMaxEvents(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{name: "limited"},
		Schedule:    &schedule.Config{MaxEvents: 2},
	})
	for i, want := range []scheduleDecision{
		{allowed: true},
		{allowed: true, expiredNow: true},
		{allowed: false},
		{allowed: false},
	} {
		checkScheduleDecision(t, p, time.Duration(i)*time.Second, want)
	}
}

func TestEvaluateScheduleDelayedStart(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{name: "delayed"},
		Schedule:    &schedule.Config{StartAfterEvents: 2, MaxEvents: 1},
	})
	for i, want := range []scheduleDecision{
		{allowed: false},
		{allowed: false},
		{allowed: true, expiredNow: true},
		{allowed: false},
	} {
		checkScheduleDecision(t, p, time.Duration(i)*time.Second, want)
	}
}

func TestEvaluateScheduleDuration(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{name: "timed"},
		Schedule:    &schedule.Config{Duration: 10 * time.Second},
	})
	checkScheduleDecision(t, p, 0, scheduleDecision{allowed: true})
	checkScheduleDecision(t, p, 5*time.Second, scheduleDecision{allowed: true})
	checkScheduleDecision(t, p, 10*time.Second, scheduleDecision{expiredNow: true})
	checkScheduleDecision(t, p, 11*time.Second, scheduleDecision{})
}

func TestEvaluateScheduleMissedWindow(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{name: "missed"},
		Schedule:    &schedule.Config{StartAfter: 10 * time.Second, Duration: 10 * time.Second},
	})
	checkScheduleDecision(t, p, 30*time.Second, scheduleDecision{expiredNow: true})
	checkScheduleDecision(t, p, 31*time.Second, scheduleDecision{})
}

func TestEvaluateScheduleUnlimited(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{name: "unlimited"},
		Schedule:    &schedule.Config{},
	})
	for _, offset := range []time.Duration{0, time.Second, time.Minute, 24 * time.Hour} {
		checkScheduleDecision(t, p, offset, scheduleDecision{allowed: true})
	}
}

func TestEvaluateScheduleWithoutInitialization(t *testing.T) {
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: pipelineTestStage{name: "uninitialized"},
		Schedule:    &schedule.Config{MaxEvents: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.evaluateSchedule(0, time.Unix(1000, 0))
	if err == nil || !strings.Contains(err.Error(), "schedules are not initialized") {
		t.Fatalf("evaluateSchedule error = %v, want uninitialized schedules error", err)
	}
	if got != (scheduleDecision{}) {
		t.Errorf("decision = %+v, want zero decision", got)
	}
}

func duplicateTestStage() pipelineTestStage {
	return pipelineTestStage{name: "duplicate", apply: func(e event.Event) ([]event.Event, error) {
		return []event.Event{e, e}, nil
	}}
}

func checkPipelineOutput(t *testing.T, p *Pipeline, input, want []string) {
	t.Helper()
	var output []string
	emit := func(e event.Event) error {
		output = append(output, string(e.Payload))
		return nil
	}
	for i, value := range input {
		e := event.Event{Key: []byte(value), Payload: []byte(value)}
		if err := p.Process(t.Context(), e, emit); err != nil {
			t.Fatalf("Process input %d (%q): %v", i, value, err)
		}
	}
	if !slices.Equal(output, want) {
		t.Errorf("emitted %v, want %v", output, want)
	}
}

func TestPipelineScheduledTransformer(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Schedule:    &schedule.Config{StartAfterEvents: 2, MaxEvents: 2},
	})
	checkPipelineOutput(t, p,
		[]string{"A", "B", "C", "D", "E"},
		[]string{"A", "B", "C", "C", "D", "D", "E"},
	)
	stats := p.Stats()[0]
	if stats.InputEvents != 2 || stats.OutputEvents != 4 {
		t.Errorf("stage input/output = %d/%d, want 2/4", stats.InputEvents, stats.OutputEvents)
	}
	if got := p.schedules[0].State(); got != schedule.Expired {
		t.Errorf("state = %v, want Expired", got)
	}
}

func TestPipelineScheduleWithoutInitialization(t *testing.T) {
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: pipelineTestStage{name: "unused", apply: func(event.Event) ([]event.Event, error) {
			t.Fatal("Apply called before schedule initialization")
			return nil, nil
		}},
		Schedule: &schedule.Config{MaxEvents: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = p.Process(t.Context(), event.Event{ID: "A"}, func(event.Event) error {
		t.Fatal("emit called before schedule initialization")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "schedules are not initialized") {
		t.Fatalf("Process error = %v, want uninitialized schedules error", err)
	}
}

func TestPipelineWithoutSchedule(t *testing.T) {
	p := NewPipeline(duplicateTestStage())
	checkPipelineOutput(t, p,
		[]string{"A", "B", "C"},
		[]string{"A", "A", "B", "B", "C", "C"},
	)
}

type recordingTestMatcher struct {
	calls []string
}

func (m *recordingTestMatcher) Validate() error { return nil }

func (m *recordingTestMatcher) Match(e event.Event) bool {
	m.calls = append(m.calls, string(e.Key))
	return true
}

func TestPipelineScheduleBeforeMatcher(t *testing.T) {
	m := &recordingTestMatcher{}
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Matcher:     m,
		Schedule:    &schedule.Config{StartAfterEvents: 2, MaxEvents: 2},
	})
	checkPipelineOutput(t, p,
		[]string{"A", "B", "C", "D", "E"},
		[]string{"A", "B", "C", "C", "D", "D", "E"},
	)
	if want := []string{"C", "D"}; !slices.Equal(m.calls, want) {
		t.Errorf("matcher called for %v, want %v", m.calls, want)
	}
}

func TestPipelineScheduleCountsUnmatchedEvents(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Matcher:     matcher.KeyMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("A")}},
		Schedule:    &schedule.Config{MaxEvents: 3},
	})
	checkPipelineOutput(t, p,
		[]string{"A", "B", "B", "A", "A"},
		[]string{"A", "A", "B", "B", "A", "A"},
	)
}

func TestPipelineIndependentSchedules(t *testing.T) {
	suffix := func(name string) pipelineTestStage {
		return pipelineTestStage{name: name, apply: func(e event.Event) ([]event.Event, error) {
			e.Payload = []byte(string(e.Payload) + "-" + name)
			return []event.Event{e}, nil
		}}
	}
	p := newScheduledTestPipeline(t,
		PipelineStep{Transformer: suffix("A"), Schedule: &schedule.Config{MaxEvents: 2}},
		PipelineStep{Transformer: suffix("B"), Schedule: &schedule.Config{StartAfterEvents: 1, MaxEvents: 2}},
	)
	checkPipelineOutput(t, p,
		[]string{"1", "2", "3", "4"},
		[]string{"1-A", "2-A-B", "3-B", "4"},
	)
}

func TestPipelineScheduleCountsDuplicates(t *testing.T) {
	dropAll := pipelineTestStage{name: "drop", apply: func(event.Event) ([]event.Event, error) {
		return nil, nil
	}}
	p := newScheduledTestPipeline(t,
		PipelineStep{Transformer: duplicateTestStage()},
		PipelineStep{Transformer: dropAll, Schedule: &schedule.Config{StartAfterEvents: 1, MaxEvents: 2}},
	)
	checkPipelineOutput(t, p,
		[]string{"A", "B", "C"},
		[]string{"A", "B", "C", "C"},
	)
}

func TestPipelineScheduleIgnoresDroppedEvents(t *testing.T) {
	filter := pipelineTestStage{name: "filter", apply: func(e event.Event) ([]event.Event, error) {
		if key := string(e.Key); key == "A" || key == "B" {
			return nil, nil
		}
		return []event.Event{e}, nil
	}}
	p := newScheduledTestPipeline(t,
		PipelineStep{Transformer: filter},
		PipelineStep{Transformer: duplicateTestStage(), Schedule: &schedule.Config{MaxEvents: 1}},
	)
	checkPipelineOutput(t, p,
		[]string{"A", "B", "C", "D", "E"},
		[]string{"C", "C", "D", "E"},
	)
}

func TestPipelineExpiredScheduleBypass(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: pipelineTestStage{name: "expired", apply: func(event.Event) ([]event.Event, error) {
			t.Fatal("Apply called after schedule expiration")
			return nil, nil
		}},
		Schedule: &schedule.Config{Duration: time.Minute},
	})
	input := event.Event{ID: "original", Key: []byte("A"), Payload: []byte("data")}
	calls := 0
	err := p.Process(t.Context(), input, func(got event.Event) error {
		calls++
		if !got.Equal(input) {
			t.Errorf("emitted %+v, want %+v", got, input)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Errorf("emit called %d times, want 1", calls)
	}
	if got := p.schedules[0].State(); got != schedule.Expired {
		t.Errorf("state = %v, want Expired", got)
	}
}

func TestPipelineSchedulePreservesMatcherStats(t *testing.T) {
	p := newScheduledTestPipeline(t, PipelineStep{
		Transformer: duplicateTestStage(),
		Matcher:     matcher.KeyMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("A")}},
		Schedule:    &schedule.Config{StartAfterEvents: 1, MaxEvents: 3},
	})
	checkPipelineOutput(t, p,
		[]string{"A", "A", "B", "A", "A"},
		[]string{"A", "A", "A", "B", "A", "A", "A"},
	)
	stats := p.Stats()[0]
	want := TransformerStats{
		Name: "duplicate", Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 3, ScheduleSkippedEvents: 2,
		Conditional: true, MatchedEvents: 2, SkippedEvents: 1,
		InputEvents: 2, OutputEvents: 4,
	}
	if stats != want {
		t.Errorf("stats = %+v, want %+v", stats, want)
	}
	if stats.ScheduleAllowedEvents != stats.MatchedEvents+stats.SkippedEvents {
		t.Errorf("inconsistent schedule and matcher stats: %+v", stats)
	}
}

func TestPipelineCopiesSteps(t *testing.T) {
	steps := []PipelineStep{{Transformer: pipelineTestStage{
		name: "original",
		apply: func(e event.Event) ([]event.Event, error) {
			e.ID = "processed"
			return []event.Event{e}, nil
		},
	}}}
	p, err := NewPipelineWithSteps(steps...)
	if err != nil {
		t.Fatal(err)
	}
	steps[0] = PipelineStep{Transformer: pipelineTestStage{
		name: "replacement",
		apply: func(event.Event) ([]event.Event, error) {
			return nil, errors.New("replacement ran")
		},
	}}
	var got string
	if err := p.Process(t.Context(), event.Event{}, func(e event.Event) error {
		got = e.ID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got != "processed" {
		t.Errorf("emitted ID %q, want processed", got)
	}
}

func TestPipelineSkippedStepPropagatesEmitError(t *testing.T) {
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: pipelineTestStage{name: "skipped", apply: func(event.Event) ([]event.Event, error) {
			t.Fatal("Apply called for a non-matching event")
			return nil, nil
		}},
		Matcher: matcher.KeyMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("other")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	input := event.Event{ID: "original", Key: []byte("key"), Payload: []byte("data")}
	failure := errors.New("emit failed")
	err = p.Process(t.Context(), input, func(e event.Event) error {
		if !e.Equal(input) {
			t.Errorf("emitted %+v, want %+v", e, input)
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Errorf("Process returned %v, want %v", err, failure)
	}
	want := TransformerStats{Name: "skipped", Conditional: true, SkippedEvents: 1}
	if got := p.Stats()[0]; got != want {
		t.Errorf("unexpected counters for skipped step: %+v", got)
	}
}

// MATCH-METRICS-05
func TestPipelineConditionalSteps(t *testing.T) {
	now := time.Unix(100, 0)
	for _, operation := range []string{"process", "flush", "flushDue"} {
		t.Run(operation, func(t *testing.T) {
			expand := func() ([]event.Event, error) {
				return []event.Event{{ID: "a"}, {ID: "b"}}, nil
			}
			source := &pipelineTestTimedStage{
				pipelineTestStage: pipelineTestStage{
					name:  "expand",
					apply: func(event.Event) ([]event.Event, error) { return expand() },
					flush: expand,
				},
				active: true, deadline: now,
				flushDue: func(time.Time) ([]event.Event, error) { return expand() },
			}
			suffix := func(name string) pipelineTestStage {
				return pipelineTestStage{name: name, apply: func(e event.Event) ([]event.Event, error) {
					e.ID += "-" + name
					return []event.Event{e}, nil
				}}
			}
			p, err := NewPipelineWithSteps(
				PipelineStep{Transformer: source, Matcher: matcher.IDMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("input")}}},
				PipelineStep{Transformer: suffix("matched"), Matcher: matcher.IDMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("b")}}},
				PipelineStep{Transformer: suffix("all")},
			)
			if err != nil {
				t.Fatal(err)
			}
			checkNextFlushAt(t, p, now, true)
			var ids []string
			emit := func(e event.Event) error {
				ids = append(ids, e.ID)
				return nil
			}
			var inputs uint64
			switch operation {
			case "process":
				inputs = 1
				err = p.Process(t.Context(), event.Event{ID: "input"}, emit)
			case "flush":
				err = p.Flush(t.Context(), emit)
			case "flushDue":
				err = p.FlushDue(t.Context(), now, emit)
			}
			if err != nil {
				t.Fatal(err)
			}
			if want := []string{"a-all", "b-matched-all"}; !slices.Equal(ids, want) {
				t.Errorf("emitted %v, want %v", ids, want)
			}
			want := []TransformerStats{
				{Name: "expand", InputEvents: inputs, OutputEvents: 2, Conditional: true, MatchedEvents: inputs},
				{Name: "matched", InputEvents: 1, OutputEvents: 1, Conditional: true, MatchedEvents: 1, SkippedEvents: 1},
				{Name: "all", InputEvents: 2, OutputEvents: 2},
			}
			if got := p.Stats(); !slices.Equal(got, want) {
				t.Errorf("stats %+v, want %+v", got, want)
			}
		})
	}
}

func TestPipelineProcessAndStats(t *testing.T) {
	var expand, filter metrics.TransformerMetrics
	p := NewPipeline(
		pipelineTestStage{name: "expand", counters: &expand, apply: func(e event.Event) ([]event.Event, error) {
			expand.AddedEvents += 2
			return []event.Event{e, {ID: "skip"}, {ID: e.ID + "-copy"}}, nil
		}},
		pipelineTestStage{name: "filter", counters: &filter, apply: func(e event.Event) ([]event.Event, error) {
			if e.ID == "skip" {
				filter.RemovedEvents++
				return nil, nil
			}
			return []event.Event{e}, nil
		}},
	)
	var ids []string
	for _, id := range []string{"a", "b"} {
		err := p.Process(t.Context(), event.Event{ID: id}, func(e event.Event) error {
			ids = append(ids, e.ID)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"a", "a-copy", "b", "b-copy"}; !slices.Equal(ids, want) {
		t.Errorf("emitted %v, want %v", ids, want)
	}
	want := []TransformerStats{
		{Name: "expand", InputEvents: 2, OutputEvents: 6, TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 4}},
		{Name: "filter", InputEvents: 6, OutputEvents: 4, TransformerMetrics: metrics.TransformerMetrics{RemovedEvents: 2}},
	}
	stats := p.Stats()
	if !slices.Equal(stats, want) {
		t.Fatalf("stats %+v, want %+v", stats, want)
	}
	stats[0].Name = "changed"
	if got := p.Stats(); !slices.Equal(got, want) {
		t.Errorf("editing stats changed pipeline stats to %+v", got)
	}
}

func TestPipelineFlushStepOnlySelectedStage(t *testing.T) {
	p := NewPipeline(
		pipelineTestStage{
			name: "first",
			apply: func(event.Event) ([]event.Event, error) {
				t.Fatal("unexpected first.Apply")
				return nil, nil
			},
			flush: func() ([]event.Event, error) {
				t.Fatal("unexpected first.Flush")
				return nil, nil
			},
		},
		pipelineTestStage{
			name: "second",
			apply: func(event.Event) ([]event.Event, error) {
				t.Fatal("unexpected second.Apply")
				return nil, nil
			},
			flush: func() ([]event.Event, error) {
				return []event.Event{{ID: "A"}, {ID: "B"}}, nil
			},
		},
		pipelineTestStage{
			name: "third",
			apply: func(e event.Event) ([]event.Event, error) {
				e.ID += "-processed"
				return []event.Event{e}, nil
			},
			flush: func() ([]event.Event, error) {
				t.Fatal("unexpected third.Flush")
				return nil, nil
			},
		},
	)

	var ids []string
	emit := func(e event.Event) error {
		ids = append(ids, e.ID)
		return nil
	}
	if err := p.flushStep(t.Context(), 1, emit); err != nil {
		t.Fatal(err)
	}
	if want := []string{"A-processed", "B-processed"}; !slices.Equal(ids, want) {
		t.Errorf("emitted %v, want %v", ids, want)
	}
	want := []TransformerStats{
		{Name: "first"},
		{Name: "second", OutputEvents: 2},
		{Name: "third", InputEvents: 2, OutputEvents: 2},
	}
	if got := p.Stats(); !slices.Equal(got, want) {
		t.Errorf("stats %+v, want %+v", got, want)
	}
}

func TestPipelineFlushThroughDownstreamStages(t *testing.T) {
	var buffered []event.Event
	var source, buffer metrics.TransformerMetrics
	p := NewPipeline(
		pipelineTestStage{name: "source", counters: &source, flush: func() ([]event.Event, error) {
			source.AddedEvents += 2
			return []event.Event{{ID: "a"}, {ID: "b"}}, nil
		}},
		pipelineTestStage{name: "buffer", counters: &buffer, apply: func(e event.Event) ([]event.Event, error) {
			e.ID += "-buffered"
			buffered = append(buffered, e)
			buffer.BufferedEvents++
			return nil, nil
		}, flush: func() ([]event.Event, error) {
			out := buffered
			buffered = nil
			buffer.BufferedEvents = 0
			return out, nil
		}},
	)
	var ids []string
	if err := p.Flush(t.Context(), func(e event.Event) error {
		ids = append(ids, e.ID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"a-buffered", "b-buffered"}; !slices.Equal(ids, want) {
		t.Errorf("emitted %v, want %v", ids, want)
	}
	want := []TransformerStats{
		{Name: "source", OutputEvents: 2, TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 2}},
		{Name: "buffer", InputEvents: 2, OutputEvents: 2},
	}
	if got := p.Stats(); !slices.Equal(got, want) {
		t.Errorf("stats %+v, want %+v", got, want)
	}
}

func TestPipelineErrors(t *testing.T) {
	failure := errors.New("failed")
	for _, operation := range []string{"process", "flush", "flushDue"} {
		for _, cause := range []string{"transformer", "emit", "cancellation"} {
			t.Run(operation+"/"+cause, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				wantErr := failure
				if cause == "cancellation" {
					cancel()
					wantErr = context.Canceled
				}
				run := func() ([]event.Event, error) {
					if cause == "cancellation" {
						t.Fatal("transformer ran after cancellation")
					}
					if cause == "transformer" {
						return nil, failure
					}
					return []event.Event{{ID: "first"}, {ID: "second"}}, nil
				}
				stage := pipelineTestStage{
					apply: func(event.Event) ([]event.Event, error) { return run() },
					flush: run,
				}
				now := time.Unix(100, 0)
				p := NewPipeline(&pipelineTestTimedStage{
					pipelineTestStage: stage, deadline: now, active: true,
					flushDue: func(time.Time) ([]event.Event, error) { return run() },
				})
				calls := 0
				emit := func(event.Event) error {
					calls++
					return failure
				}
				var err error
				switch operation {
				case "process":
					err = p.Process(ctx, event.Event{}, emit)
				case "flush":
					err = p.Flush(ctx, emit)
				case "flushDue":
					err = p.FlushDue(ctx, now, emit)
				}
				if !errors.Is(err, wantErr) {
					t.Errorf("got error %v, want %v", err, wantErr)
				}
				var wantApply, wantFlush uint64
				if cause == "transformer" {
					if operation == "process" {
						wantApply = 1
					} else {
						wantFlush = 1
					}
				}
				if got := p.Stats()[0]; got.ApplyErrors != wantApply || got.FlushErrors != wantFlush {
					t.Errorf("ApplyErrors, FlushErrors = %d, %d; want %d, %d", got.ApplyErrors, got.FlushErrors, wantApply, wantFlush)
				}
				wantCalls := 0
				if cause == "emit" {
					wantCalls = 1
				}
				if calls != wantCalls {
					t.Errorf("emit called %d times, want %d", calls, wantCalls)
				}
			})
		}
	}
}

func TestPipelineDropReorderDuplicateAndDelay(t *testing.T) {
	filter, err := drop.New(0.5, 1) // This seed drops the fourth input.
	if err != nil {
		t.Fatal(err)
	}
	window, err := reorder.New(2, 1)
	if err != nil {
		t.Fatal(err)
	}
	copies, err := duplicate.New(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	delay, err := sync_delay.New(1, time.Nanosecond, time.Nanosecond, 1)
	if err != nil {
		t.Fatal(err)
	}
	p := NewPipeline(filter, window, copies, delay)
	var ids []string
	emit := func(e event.Event) error {
		ids = append(ids, e.ID)
		return nil
	}
	for i, id := range []string{"a", "b", "c", "d"} {
		if err := p.Process(t.Context(), event.Event{ID: id}, emit); err != nil {
			t.Fatal(err)
		}
		if want := []int{0, 4, 4, 4}[i]; len(ids) != want {
			t.Fatalf("after processing %q, got %d emissions, want %d", id, len(ids), want)
		}
	}
	slices.Sort(ids)
	if want := []string{"a", "a", "b", "b"}; !slices.Equal(ids, want) {
		t.Fatalf("full window emitted %v, want %v", ids, want)
	}
	ids = nil
	if err := p.Flush(t.Context(), emit); err != nil {
		t.Fatal(err)
	}
	if want := []string{"c", "c"}; !slices.Equal(ids, want) {
		t.Errorf("partial window emitted %v, want %v", ids, want)
	}
	if got := filter.Metrics().RemovedEvents; got != 1 {
		t.Errorf("dropped %d events, want 1", got)
	}
	if got := delay.Metrics().DelayedEvents; got != 6 {
		t.Errorf("delayed %d events, want 6", got)
	}
}

type pipelineTestTimedStage struct {
	pipelineTestStage
	deadline time.Time
	active   bool
	flushDue func(time.Time) ([]event.Event, error)
}

func (s *pipelineTestTimedStage) NextFlushAt() (time.Time, bool) {
	return s.deadline, s.active
}

func (s *pipelineTestTimedStage) FlushDue(
	_ context.Context,
	now time.Time,
) ([]event.Event, error) {
	if s.flushDue == nil {
		return nil, nil
	}

	return s.flushDue(now)
}

func checkNextFlushAt(t *testing.T, p *Pipeline, want time.Time, active bool) {
	t.Helper()
	got, ok := p.NextFlushAt()
	if ok != active || (active && !got.Equal(want)) {
		t.Fatalf("NextFlushAt() = (%v, %t), want (%v, %t)", got, ok, want, active)
	}
}

func TestPipelineNextFlushAtEmpty(t *testing.T) {
	checkNextFlushAt(t, NewPipeline(), time.Time{}, false)
}

func TestPipelineNextFlushAtUntimed(t *testing.T) {
	checkNextFlushAt(t, NewPipeline(pipelineTestStage{}), time.Time{}, false)
}

func TestPipelineNextFlushAtInactive(t *testing.T) {
	stage := &pipelineTestTimedStage{deadline: time.Unix(1, 0)}
	checkNextFlushAt(t, NewPipeline(stage), time.Time{}, false)
}

func TestPipelineNextFlushAtSingle(t *testing.T) {
	want := time.Now().Add(time.Hour)
	stage := &pipelineTestTimedStage{deadline: want, active: true}
	checkNextFlushAt(t, NewPipeline(stage), want, true)
}

func TestPipelineNextFlushAtEarliest(t *testing.T) {
	want := time.Now().Add(time.Hour)
	p := NewPipeline(
		&pipelineTestTimedStage{deadline: want.Add(2 * time.Hour), active: true},
		&pipelineTestTimedStage{deadline: want, active: true},
		pipelineTestStage{},
		&pipelineTestTimedStage{deadline: want.Add(-time.Hour)},
		&pipelineTestTimedStage{deadline: want.Add(time.Hour), active: true},
	)
	checkNextFlushAt(t, p, want, true)
}

func TestPipelineNextFlushAtOverdue(t *testing.T) {
	want := time.Unix(1, 0)
	stage := &pipelineTestTimedStage{deadline: want, active: true}
	checkNextFlushAt(t, NewPipeline(stage), want, true)
}

func TestPipelineNextFlushAtChanged(t *testing.T) {
	stage := &pipelineTestTimedStage{deadline: time.Now().Add(time.Hour), active: true}
	p := NewPipeline(stage)
	checkNextFlushAt(t, p, stage.deadline, true)
	stage.deadline = stage.deadline.Add(time.Minute)
	checkNextFlushAt(t, p, stage.deadline, true)
	stage.active = false
	checkNextFlushAt(t, p, time.Time{}, false)
}

func TestPipelineFlushDue(t *testing.T) {
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		name        string
		deadline    time.Time
		active, due bool
	}{
		{"inactive", now, false, false},
		{"future", now.Add(time.Nanosecond), true, false},
		{"at deadline", now, true, true},
		{"overdue", now.Add(-time.Nanosecond), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &pipelineTestTimedStage{deadline: tc.deadline, active: tc.active,
				flushDue: func(got time.Time) ([]event.Event, error) {
					if !tc.due || !got.Equal(now) {
						t.Fatalf("unexpected timed flush at %v", got)
					}
					return []event.Event{{ID: "a"}, {ID: "b"}}, nil
				},
			}
			downstream := pipelineTestStage{
				apply: func(e event.Event) ([]event.Event, error) {
					e.ID += "-processed"
					return []event.Event{e}, nil
				},
				flush: func() ([]event.Event, error) {
					t.Fatal("untimed stage was flushed")
					return nil, nil
				},
			}
			p := NewPipeline(source, downstream)
			var ids []string
			if err := p.FlushDue(t.Context(), now, func(e event.Event) error {
				ids = append(ids, e.ID)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.due {
				want = []string{"a-processed", "b-processed"}
			}
			if !slices.Equal(ids, want) {
				t.Errorf("emitted %v, want %v", ids, want)
			}
			count := uint64(len(want))
			wantStats := []TransformerStats{{OutputEvents: count}, {InputEvents: count, OutputEvents: count}}
			if got := p.Stats(); !slices.Equal(got, wantStats) {
				t.Errorf("stats %+v, want %+v", got, wantStats)
			}
		})
	}
}

type conditionalReorderTest struct {
	p   *Pipeline
	ids []string
}

func newConditionalReorderTest(t *testing.T) *conditionalReorderTest {
	t.Helper()
	window, err := reorder.NewWithFlushTimeout(3, 42, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPipelineWithSteps(PipelineStep{
		Transformer: window,
		Matcher:     matcher.KeyMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("match")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &conditionalReorderTest{p: p}
}

func (r *conditionalReorderTest) emit(e event.Event) error {
	r.ids = append(r.ids, e.ID)
	return nil
}

func (r *conditionalReorderTest) process(t *testing.T, key string, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if err := r.p.Process(t.Context(), event.Event{ID: id, Key: []byte(key)}, r.emit); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConditionalReorderWindow(t *testing.T) {
	r := newConditionalReorderTest(t)
	r.process(t, "match", "a")
	r.process(t, "other", "x")
	r.process(t, "match", "b")
	if !slices.Equal(r.ids, []string{"x"}) {
		t.Fatalf("before third match emitted %v, want only x", r.ids)
	}
	r.process(t, "match", "c")
	slices.Sort(r.ids[1:])
	if !slices.Equal(r.ids, []string{"x", "a", "b", "c"}) {
		t.Fatalf("unexpected window output %v", r.ids)
	}
	checkNextFlushAt(t, r.p, time.Time{}, false)
}

func (r *conditionalReorderTest) checkStats(t *testing.T, buffered, output uint64) {
	t.Helper()
	got := r.p.Stats()[0]
	if !got.Conditional || got.MatchedEvents != 1 || got.SkippedEvents != 1 ||
		got.InputEvents != 1 || got.BufferedEvents != buffered || got.OutputEvents != output {
		t.Errorf("reorder stats %+v, want one match, one skip, buffered=%d, output=%d", got, buffered, output)
	}
}

// MATCH-METRICS-06
func TestConditionalReorderFlush(t *testing.T) {
	r := newConditionalReorderTest(t)
	r.process(t, "match", "a")
	r.process(t, "other", "x")
	if !slices.Equal(r.ids, []string{"x"}) {
		t.Fatalf("before flush emitted %v, want only x", r.ids)
	}
	r.checkStats(t, 1, 0)
	if err := r.p.Flush(t.Context(), r.emit); err != nil {
		t.Fatal(err)
	}
	r.checkStats(t, 0, 1)
	if !slices.Equal(r.ids, []string{"x", "a"}) {
		t.Fatalf("after flush emitted %v, want [x a]", r.ids)
	}
	checkNextFlushAt(t, r.p, time.Time{}, false)
}

func TestConditionalReorderDeadline(t *testing.T) {
	r := newConditionalReorderTest(t)
	r.process(t, "other", "x")
	checkNextFlushAt(t, r.p, time.Time{}, false)
	r.process(t, "match", "a")
	deadline, ok := r.p.NextFlushAt()
	if !ok {
		t.Fatal("missing deadline after match")
	}
	r.process(t, "other", "y")
	checkNextFlushAt(t, r.p, deadline, true)
}

// MATCH-METRICS-07
func TestConditionalReorderFlushDue(t *testing.T) {
	r := newConditionalReorderTest(t)
	r.process(t, "match", "a")
	r.process(t, "other", "x")
	deadline, ok := r.p.NextFlushAt()
	if !ok {
		t.Fatal("missing deadline after match")
	}
	if err := r.p.FlushDue(t.Context(), deadline.Add(-time.Nanosecond), r.emit); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.ids, []string{"x"}) {
		t.Fatalf("before deadline emitted %v, want only x", r.ids)
	}
	r.checkStats(t, 1, 0)
	if err := r.p.FlushDue(t.Context(), deadline, r.emit); err != nil {
		t.Fatal(err)
	}
	r.checkStats(t, 0, 1)
	if !slices.Equal(r.ids, []string{"x", "a"}) {
		t.Fatalf("at deadline emitted %v, want [x a]", r.ids)
	}
	checkNextFlushAt(t, r.p, time.Time{}, false)
}

func TestConditionalReorderDeterminism(t *testing.T) {
	baseline := newConditionalReorderTest(t)
	mixed := newConditionalReorderTest(t)
	ids := []string{"a", "b", "c", "d", "e", "f"}
	baseline.process(t, "match", ids...)
	for _, id := range ids {
		mixed.process(t, "other", "x")
		mixed.process(t, "match", id)
	}
	got := slices.DeleteFunc(mixed.ids, func(id string) bool { return id == "x" })
	if len(got) != len(ids) || !slices.Equal(got, baseline.ids) {
		t.Fatalf("matched order with bypass %v, without bypass %v", got, baseline.ids)
	}
}
