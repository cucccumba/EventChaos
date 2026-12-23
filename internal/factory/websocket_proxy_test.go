package factory

import (
	"reflect"
	"testing"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/scenario"
	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
)

func TestEmptyPipelineStepFactory(t *testing.T) {
	factory := buildPipelineStepFactory(nil)

	if factory != nil {
		t.Fatal("empty pipeline must use passthrough")
	}
}

func TestPipelineStepFactoryCreatesFreshInstances(
	t *testing.T,
) {
	factory := buildPipelineStepFactory(
		[]scenario.TransformerStepConfig{
			{Transformer: scenario.DuplicateConfig{
				Probability: 0.5,
			}},
			{Transformer: scenario.ReorderConfig{
				Window: 4,
			}},
		},
	)

	first, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}

	second, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}

	if len(first) != 2 || len(second) != 2 {
		t.Fatal("unexpected transformer count")
	}

	for i := range first {
		if first[i].Transformer == second[i].Transformer {
			t.Fatalf(
				"transformer %d instance is shared",
				i,
			)
		}
	}
}

func TestPipelineStepFactoryCopiesConfigs(
	t *testing.T,
) {
	configs := []scenario.TransformerStepConfig{
		{
			Transformer: scenario.DuplicateConfig{Probability: 0.5},
			Matcher: matchconfig.IDMatcherConfig{
				Matcher: matchconfig.ExactMatcherConfig{Expected: []byte("keep")},
			},
		},
	}

	factory := buildPipelineStepFactory(configs)

	configs[0] = scenario.TransformerStepConfig{
		Transformer: scenario.DropConfig{Probability: 0.1},
	}

	steps, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}

	if len(steps) != 1 {
		t.Fatal("unexpected transformer count")
	}

	if steps[0].Transformer.Name() != "duplicate" {
		t.Fatal("factory configuration was modified")
	}
	m := steps[0].Matcher
	if m == nil || !m.Match(event.Event{ID: "keep"}) || m.Match(event.Event{ID: "other"}) {
		t.Fatal("factory did not preserve the original matcher")
	}
}

func TestPipelineStepFactoryForwardsSeed(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{Transformer: scenario.DuplicateConfig{Probability: 0.4}},
		{Transformer: scenario.DropConfig{Probability: 0.2}},
		{Transformer: scenario.ReorderConfig{Window: 5}},
	}
	factory := buildPipelineStepFactory(configs)
	for _, seed := range []int64{71, 72} {
		steps, err := factory(seed)
		if err != nil {
			t.Fatal(err)
		}
		pipeline, err := engine.NewPipelineWithSteps(steps...)
		if err != nil {
			t.Fatal(err)
		}
		got := collectPipelineIDs(t, pipeline)
		want := runPipeline(t, configs, seed)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("factory output differs from BuildPipelineSteps for seed %d", seed)
		}
	}
}
