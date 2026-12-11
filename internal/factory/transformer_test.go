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

	pipeline := engine.NewPipeline(transformers...)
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
