package factory

import (
	"context"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/scenario"
	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
	"github.com/cucccumba/eventchaos/internal/schedule"
)

func TestBuildPipelineSteps(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{Transformer: scenario.DuplicateConfig{
			Probability: 0.2,
		}},
		{Transformer: scenario.DropConfig{
			Probability: 0.05,
		}},
		{Transformer: scenario.ReorderConfig{
			Window: 5,
		}},
		{Transformer: scenario.SyncDelayConfig{
			Probability: 0.5,
			MinDelay:    100 * time.Millisecond,
			MaxDelay:    500 * time.Millisecond,
		}},
	}

	steps, err := BuildPipelineSteps(configs, 42)
	if err != nil {
		t.Fatal(err)
	}

	expected := []string{
		"duplicate",
		"drop",
		"reorder",
		"sync-delay",
	}

	if len(steps) != len(expected) {
		t.Fatalf(
			"expected %d steps, got %d",
			len(expected),
			len(steps),
		)
	}

	for i, step := range steps {
		if step.Matcher != nil {
			t.Fatalf("step %d: unexpected matcher %T", i, step.Matcher)
		}
		if step.Schedule != nil {
			t.Fatalf("step %d: unexpected schedule %+v", i, step.Schedule)
		}
		if step.Transformer.Name() != expected[i] {
			t.Fatalf(
				"transformer %d: expected %s, got %s",
				i,
				expected[i],
				step.Transformer.Name(),
			)
		}
	}
}

func TestBuildPipelineStepsWithSchedule(t *testing.T) {
	cfg := schedule.Config{
		StartAfter: 10 * time.Second,
		Duration:   30 * time.Second,
		MaxEvents:  100,
	}
	configs := []scenario.TransformerStepConfig{{
		Transformer: scenario.DropConfig{Probability: 0.5},
		Schedule:    &cfg,
	}}

	steps, err := BuildPipelineSteps(configs, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 1 {
		t.Fatalf("got %d steps, want 1", len(steps))
	}
	if got := steps[0].Schedule; got == nil || *got != cfg {
		t.Errorf("schedule = %+v, want %+v", got, cfg)
	}
}

func TestBuildPipelineStepsWithMatcherAndSchedule(t *testing.T) {
	cfg := schedule.Config{StartAfterEvents: 10, MaxEvents: 20}
	configs := []scenario.TransformerStepConfig{{
		Transformer: scenario.DuplicateConfig{Probability: 1},
		Matcher: matchconfig.KeyMatcherConfig{
			Matcher: matchconfig.ExactMatcherConfig{Expected: []byte("orders")},
		},
		Schedule: &cfg,
	}}

	steps, err := BuildPipelineSteps(configs, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 1 {
		t.Fatalf("got %d steps, want 1", len(steps))
	}
	step := steps[0]
	if step.Matcher == nil {
		t.Fatal("missing matcher")
	}
	if !step.Matcher.Match(event.Event{Key: []byte("orders")}) {
		t.Error("expected matcher to match orders")
	}
	if step.Schedule == nil || *step.Schedule != cfg {
		t.Errorf("schedule = %+v, want %+v", step.Schedule, cfg)
	}
}

func TestBuildPipelineStepsMixedSchedules(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{
			Transformer: scenario.DropConfig{Probability: 0.5},
			Schedule:    &schedule.Config{Duration: time.Minute},
		},
		{Transformer: scenario.DuplicateConfig{Probability: 1}},
		{
			Transformer: scenario.ReorderConfig{Window: 5},
			Schedule:    &schedule.Config{StartAfterEvents: 100, MaxEvents: 50},
		},
		{
			Transformer: scenario.SyncDelayConfig{
				Probability: 1,
				MinDelay:    time.Second,
				MaxDelay:    time.Second,
			},
			Schedule: &schedule.Config{},
		},
	}

	steps, err := BuildPipelineSteps(configs, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != len(configs) {
		t.Fatalf("got %d steps, want %d", len(steps), len(configs))
	}
	names := []string{"drop", "duplicate", "reorder", "sync-delay"}
	for i, step := range steps {
		if got := step.Transformer.Name(); got != names[i] {
			t.Errorf("step %d: transformer = %q, want %q", i, got, names[i])
		}
		if want := configs[i].Schedule; !reflect.DeepEqual(step.Schedule, want) {
			t.Errorf("step %d: schedule = %+v, want %+v", i, step.Schedule, want)
		}
	}
}

func TestBuildRepeatedPipelineSteps(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{Transformer: scenario.DuplicateConfig{Probability: 1}},
		{Transformer: scenario.DropConfig{Probability: 0}},
		{Transformer: scenario.DuplicateConfig{Probability: 0}},
	}

	steps, err := BuildPipelineSteps(configs, 42)
	if err != nil {
		t.Fatal(err)
	}

	if len(steps) != 3 {
		t.Fatal("expected three steps")
	}

	expected := []string{
		"duplicate",
		"drop",
		"duplicate",
	}

	for i, step := range steps {
		if step.Transformer.Name() != expected[i] {
			t.Fatalf(
				"unexpected transformer at index %d",
				i,
			)
		}
	}

	if steps[0].Transformer == steps[2].Transformer {
		t.Fatal("expected independent instances")
	}

	ctx := context.Background()

	first, err := steps[0].Transformer.Apply(
		ctx,
		event.Event{},
	)
	if err != nil {
		t.Fatal(err)
	}

	second, err := steps[2].Transformer.Apply(
		ctx,
		event.Event{},
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(first) != 2 || len(second) != 1 {
		t.Fatal("unexpected transformer behavior")
	}
}

func TestBuildPipelineStepsIndependentState(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{Transformer: scenario.DuplicateConfig{Probability: 1}},
		{Transformer: scenario.DuplicateConfig{Probability: 1}},
	}

	steps, err := BuildPipelineSteps(configs, 42)
	if err != nil {
		t.Fatal(err)
	}

	_, err = steps[0].Transformer.Apply(
		context.Background(),
		event.Event{},
	)
	if err != nil {
		t.Fatal(err)
	}

	if steps[0].Transformer.Metrics().AddedEvents != 1 {
		t.Fatal("expected one added event")
	}

	if steps[1].Transformer.Metrics().AddedEvents != 0 {
		t.Fatal("steps share internal state")
	}
}

func TestBuildPipelineStepsInvalidConfig(t *testing.T) {
	tests := []struct {
		name   string
		config scenario.TransformerConfig
	}{
		{
			name:   "nil config",
			config: nil,
		},
		{
			name: "invalid duplicate",
			config: scenario.DuplicateConfig{
				Probability: 2,
			},
		},
		{
			name: "invalid drop",
			config: scenario.DropConfig{
				Probability: -1,
			},
		},
		{
			name: "invalid reorder",
			config: scenario.ReorderConfig{
				Window: 1,
			},
		},
		{
			name: "invalid sync delay",
			config: scenario.SyncDelayConfig{
				Probability: 1,
				MinDelay:    time.Second,
				MaxDelay:    time.Millisecond,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			configs := []scenario.TransformerStepConfig{
				{Transformer: scenario.DropConfig{Probability: 0}},
				{Transformer: tt.config},
			}

			steps, err := BuildPipelineSteps(
				configs,
				42,
			)

			if err == nil {
				t.Fatal("expected error")
			}

			if steps != nil {
				t.Fatal("expected nil steps")
			}

			if !strings.Contains(
				err.Error(),
				"build transformer 1",
			) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func runPipeline(
	t *testing.T,
	configs []scenario.TransformerStepConfig,
	seed int64,
) []string {
	t.Helper()

	steps, err := BuildPipelineSteps(configs, seed)
	if err != nil {
		t.Fatal(err)
	}

	pipeline, err := engine.NewPipelineWithSteps(steps...)
	if err != nil {
		t.Fatal(err)
	}
	return collectPipelineIDs(t, pipeline)
}

func collectPipelineIDs(t *testing.T, pipeline *engine.Pipeline) []string {
	t.Helper()
	ctx := context.Background()

	var result []string

	emit := func(e event.Event) error {
		result = append(result, e.ID)
		return nil
	}

	for i := 0; i < 128; i++ {
		e := event.Event{
			ID: strconv.Itoa(i),
		}

		if err := pipeline.Process(ctx, e, emit); err != nil {
			t.Fatal(err)
		}
	}

	if err := pipeline.Flush(ctx, emit); err != nil {
		t.Fatal(err)
	}

	return result
}

func TestBuildPipelineStepsEmpty(t *testing.T) {
	steps, err := BuildPipelineSteps(nil, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 0 {
		t.Fatalf("expected no steps, got %d", len(steps))
	}
	pipeline, err := engine.NewPipelineWithSteps(steps...)
	if err != nil {
		t.Fatal(err)
	}
	got := collectPipelineIDs(t, pipeline)
	if len(got) != 128 {
		t.Fatalf("expected 128 events, got %d", len(got))
	}
	for i, id := range got {
		if id != strconv.Itoa(i) {
			t.Fatalf("event %d: got ID %q", i, id)
		}
	}
}

func TestBuildPipelineStepsConditional(t *testing.T) {
	steps, err := BuildPipelineSteps([]scenario.TransformerStepConfig{
		{
			Transformer: scenario.DuplicateConfig{Probability: 1},
			Matcher: matchconfig.KeyMatcherConfig{
				Matcher: matchconfig.ExactMatcherConfig{Expected: []byte("orders")},
			},
		},
		{
			Transformer: scenario.DropConfig{Probability: 1},
			Matcher: matchconfig.IDMatcherConfig{
				Matcher: matchconfig.RegexMatcherConfig{Pattern: "^test-"},
			},
		},
	}, 42)
	if err != nil {
		t.Fatal(err)
	}
	pipeline, err := engine.NewPipelineWithSteps(steps...)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	emit := func(ev event.Event) error {
		got = append(got, ev.ID)
		return nil
	}
	ctx := context.Background()
	for _, ev := range []event.Event{
		{ID: "one", Key: []byte("orders")},
		{ID: "test-two"},
		{ID: "test-three", Key: []byte("orders")},
		{ID: "four"},
	} {
		if err := pipeline.Process(ctx, ev, emit); err != nil {
			t.Fatal(err)
		}
	}
	if err := pipeline.Flush(ctx, emit); err != nil {
		t.Fatal(err)
	}
	want := []string{"one", "one", "four"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestBuildPipelineStepsInvalidMatcher(t *testing.T) {
	steps, err := BuildPipelineSteps([]scenario.TransformerStepConfig{
		{Transformer: scenario.DuplicateConfig{Probability: 1}},
		{
			Transformer: scenario.DropConfig{Probability: 1},
			Matcher: matchconfig.IDMatcherConfig{
				Matcher: matchconfig.RegexMatcherConfig{Pattern: "["},
			},
		},
	}, 42)
	if steps != nil || err == nil || !strings.Contains(err.Error(), "build transformer 1 matcher") {
		t.Fatalf("got (%v, %v), want nil and matcher error for step 1", steps, err)
	}
}

func TestBuildPipelineStepsDeterministic(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{Transformer: scenario.DuplicateConfig{Probability: 0.4}},
		{Transformer: scenario.DropConfig{Probability: 0.1}},
		{Transformer: scenario.ReorderConfig{Window: 5}},
		{Transformer: scenario.DuplicateConfig{Probability: 0.2}},
	}

	first := runPipeline(t, configs, 42)
	second := runPipeline(t, configs, 42)

	if len(first) == 0 {
		t.Fatal("expected output events")
	}

	if !reflect.DeepEqual(first, second) {
		t.Fatal("pipeline execution is not deterministic")
	}
}

func TestBuildPipelineStepsDifferentSeeds(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{Transformer: scenario.DuplicateConfig{Probability: 0.5}},
		{Transformer: scenario.DropConfig{Probability: 0.2}},
		{Transformer: scenario.ReorderConfig{Window: 5}},
	}

	first := runPipeline(t, configs, 42)
	second := runPipeline(t, configs, 43)

	if reflect.DeepEqual(first, second) {
		t.Fatal("expected different output sequences")
	}
}

func TestBuildPipelineStepsIndependentSeeds(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{Transformer: scenario.DuplicateConfig{Probability: 0.5}},
		{Transformer: scenario.DuplicateConfig{Probability: 0.5}},
	}

	steps, err := BuildPipelineSteps(configs, 42)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	var first, second [128]int

	for i := range first {
		e := event.Event{}

		a, err := steps[0].Transformer.Apply(ctx, e)
		if err != nil {
			t.Fatal(err)
		}

		b, err := steps[1].Transformer.Apply(ctx, e)
		if err != nil {
			t.Fatal(err)
		}

		first[i] = len(a)
		second[i] = len(b)
	}

	if first == second {
		t.Fatal("steps produce identical sequences")
	}
}
