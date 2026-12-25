package factory

import (
	"reflect"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/scenario"
	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
	"github.com/cucccumba/eventchaos/internal/schedule"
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

func TestPipelineStepFactoryCopiesScheduleConfig(t *testing.T) {
	cfg := &schedule.Config{MaxEvents: 10, Duration: time.Minute}
	want := *cfg
	configs := []scenario.TransformerStepConfig{{
		Transformer: scenario.DropConfig{Probability: 1},
		Schedule:    cfg,
	}}
	factory := buildPipelineStepFactory(configs)
	cfg.MaxEvents = 999
	cfg.Duration = time.Hour

	steps, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 1 {
		t.Fatalf("got %d steps, want 1", len(steps))
	}
	if got := steps[0].Schedule; got == nil || *got != want {
		t.Errorf("schedule = %+v, want %+v", got, want)
	}
}

func TestPipelineStepFactoryPreservesSchedules(t *testing.T) {
	configs := []scenario.TransformerStepConfig{
		{Transformer: scenario.DropConfig{Probability: 1}, Schedule: &schedule.Config{Duration: 30 * time.Second}},
		{Transformer: scenario.DuplicateConfig{Probability: 1}},
		{Transformer: scenario.ReorderConfig{Window: 5}, Schedule: &schedule.Config{MaxEvents: 10}},
	}
	factory := buildPipelineStepFactory(configs)
	first, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}
	second, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != len(configs) || len(second) != len(configs) {
		t.Fatalf("got %d/%d steps, want %d each", len(first), len(second), len(configs))
	}
	for i, cfg := range configs {
		if !reflect.DeepEqual(first[i].Schedule, cfg.Schedule) || !reflect.DeepEqual(second[i].Schedule, cfg.Schedule) {
			t.Errorf("step %d: schedules = %+v/%+v, want %+v", i, first[i].Schedule, second[i].Schedule, cfg.Schedule)
		}
		if first[i].Transformer == second[i].Transformer {
			t.Errorf("step %d shares transformer instance", i)
		}
	}
}

func TestWebSocketProxyOptionsWithSchedules(t *testing.T) {
	wantUp := schedule.Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second}
	wantDown := schedule.Config{StartAfterEvents: 100, MaxEvents: 50}
	var cfg scenario.WebSocketProxyConfig
	cfg.DownstreamToUpstream.Transforms = []scenario.TransformerStepConfig{{
		Transformer: scenario.DropConfig{Probability: 0.1},
		Schedule:    &wantUp,
	}}
	cfg.UpstreamToDownstream.Transforms = []scenario.TransformerStepConfig{{
		Transformer: scenario.DuplicateConfig{Probability: 0.5},
		Schedule:    &wantDown,
	}}

	options, err := buildWebSocketProxyOptions(cfg, 42)
	if err != nil {
		t.Fatal(err)
	}
	upFactory := options.DownstreamToUpstream.PipelineStepFactory
	downFactory := options.UpstreamToDownstream.PipelineStepFactory
	if upFactory == nil || downFactory == nil {
		t.Fatal("expected pipeline step factories in both directions")
	}
	up, err := upFactory(42)
	if err != nil {
		t.Fatal(err)
	}
	down, err := downFactory(42)
	if err != nil {
		t.Fatal(err)
	}
	if len(up) != 1 || len(down) != 1 {
		t.Fatalf("got %d/%d steps, want 1 each", len(up), len(down))
	}
	if got := up[0].Schedule; got == nil || *got != wantUp {
		t.Errorf("downstream_to_upstream schedule = %+v, want %+v", got, wantUp)
	}
	if got := down[0].Schedule; got == nil || *got != wantDown {
		t.Errorf("upstream_to_downstream schedule = %+v, want %+v", got, wantDown)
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
