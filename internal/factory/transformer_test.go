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
)

func TestBuildTransformers(t *testing.T) {
	configs := []scenario.TransformerConfig{
		scenario.DuplicateConfig{
			Probability: 0.2,
		},
		scenario.DropConfig{
			Probability: 0.05,
		},
		scenario.ReorderConfig{
			Window: 5,
		},
		scenario.SyncDelayConfig{
			Probability: 0.5,
			MinDelay:    100 * time.Millisecond,
			MaxDelay:    500 * time.Millisecond,
		},
	}

	transformers, err := BuildTransformers(configs, 42)
	if err != nil {
		t.Fatal(err)
	}

	expected := []string{
		"duplicate",
		"drop",
		"reorder",
		"sync-delay",
	}

	if len(transformers) != len(expected) {
		t.Fatalf(
			"expected %d transformers, got %d",
			len(expected),
			len(transformers),
		)
	}

	for i, transformer := range transformers {
		if transformer.Name() != expected[i] {
			t.Fatalf(
				"transformer %d: expected %s, got %s",
				i,
				expected[i],
				transformer.Name(),
			)
		}
	}
}

func TestBuildEmptyTransformers(t *testing.T) {
	transformers, err := BuildTransformers(nil, 42)
	if err != nil {
		t.Fatal(err)
	}

	if len(transformers) != 0 {
		t.Fatal("expected empty transformers")
	}
}

func TestBuildRepeatedTransformers(t *testing.T) {
	configs := []scenario.TransformerConfig{
		scenario.DuplicateConfig{Probability: 1},
		scenario.DropConfig{Probability: 0},
		scenario.DuplicateConfig{Probability: 0},
	}

	transformers, err := BuildTransformers(configs, 42)
	if err != nil {
		t.Fatal(err)
	}

	if len(transformers) != 3 {
		t.Fatal("expected three transformers")
	}

	expected := []string{
		"duplicate",
		"drop",
		"duplicate",
	}

	for i, transformer := range transformers {
		if transformer.Name() != expected[i] {
			t.Fatalf(
				"unexpected transformer at index %d",
				i,
			)
		}
	}

	if transformers[0] == transformers[2] {
		t.Fatal("expected independent instances")
	}

	ctx := context.Background()

	first, err := transformers[0].Apply(
		ctx,
		event.Event{},
	)
	if err != nil {
		t.Fatal(err)
	}

	second, err := transformers[2].Apply(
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

func TestBuildTransformersIndependentState(t *testing.T) {
	configs := []scenario.TransformerConfig{
		scenario.DuplicateConfig{Probability: 1},
		scenario.DuplicateConfig{Probability: 1},
	}

	transformers, err := BuildTransformers(configs, 42)
	if err != nil {
		t.Fatal(err)
	}

	_, err = transformers[0].Apply(
		context.Background(),
		event.Event{},
	)
	if err != nil {
		t.Fatal(err)
	}

	if transformers[0].Metrics().AddedEvents != 1 {
		t.Fatal("expected one added event")
	}

	if transformers[1].Metrics().AddedEvents != 0 {
		t.Fatal("transformers share internal state")
	}
}

func TestBuildTransformersInvalidConfig(t *testing.T) {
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
			configs := []scenario.TransformerConfig{
				scenario.DropConfig{Probability: 0},
				tt.config,
			}

			transformers, err := BuildTransformers(
				configs,
				42,
			)

			if err == nil {
				t.Fatal("expected error")
			}

			if transformers != nil {
				t.Fatal("expected nil transformers")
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
	configs []scenario.TransformerConfig,
	seed int64,
) []string {
	t.Helper()

	transformers, err := BuildTransformers(configs, seed)
	if err != nil {
		t.Fatal(err)
	}

	return collectPipelineIDs(t, engine.NewPipeline(transformers...))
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

func TestBuildPipelineStepsUnconditional(t *testing.T) {
	configs := []scenario.TransformerConfig{
		scenario.DuplicateConfig{Probability: 0.4},
		scenario.DropConfig{Probability: 0.2},
		scenario.ReorderConfig{Window: 5},
	}
	stepConfigs := make([]scenario.TransformerStepConfig, len(configs))
	for i, cfg := range configs {
		stepConfigs[i].Transformer = cfg
	}
	const seed = 71
	steps, err := BuildPipelineSteps(stepConfigs, seed)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != len(configs) {
		t.Fatalf("got %d steps, want %d", len(steps), len(configs))
	}
	for i, step := range steps {
		if step.Matcher != nil {
			t.Fatalf("step %d: unexpected matcher %T", i, step.Matcher)
		}
	}
	pipeline, err := engine.NewPipelineWithSteps(steps...)
	if err != nil {
		t.Fatal(err)
	}
	got := collectPipelineIDs(t, pipeline)
	want := runPipeline(t, configs, seed)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("different output for seed %d: got %v, want %v", seed, got, want)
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

func TestBuildTransformersDeterministic(t *testing.T) {
	configs := []scenario.TransformerConfig{
		scenario.DuplicateConfig{Probability: 0.4},
		scenario.DropConfig{Probability: 0.1},
		scenario.ReorderConfig{Window: 5},
		scenario.DuplicateConfig{Probability: 0.2},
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

func TestBuildTransformersDifferentSeeds(t *testing.T) {
	configs := []scenario.TransformerConfig{
		scenario.DuplicateConfig{Probability: 0.5},
		scenario.DropConfig{Probability: 0.2},
		scenario.ReorderConfig{Window: 5},
	}

	first := runPipeline(t, configs, 42)
	second := runPipeline(t, configs, 43)

	if reflect.DeepEqual(first, second) {
		t.Fatal("expected different output sequences")
	}
}

func TestBuildTransformersIndependentSeeds(t *testing.T) {
	configs := []scenario.TransformerConfig{
		scenario.DuplicateConfig{Probability: 0.5},
		scenario.DuplicateConfig{Probability: 0.5},
	}

	transformers, err := BuildTransformers(configs, 42)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	var first, second [128]int

	for i := range first {
		e := event.Event{}

		a, err := transformers[0].Apply(ctx, e)
		if err != nil {
			t.Fatal(err)
		}

		b, err := transformers[1].Apply(ctx, e)
		if err != nil {
			t.Fatal(err)
		}

		first[i] = len(a)
		second[i] = len(b)
	}

	if first == second {
		t.Fatal("transformers produce identical sequences")
	}
}
