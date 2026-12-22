package websocket

import (
	"context"
	"errors"
	"testing"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/transform/duplicate"
)

func TestBuildEmptyPipeline(t *testing.T) {
	pipeline, err := buildPipeline(
		DownstreamToUpstream,
		DirectionOptions{},
		42,
	)
	if err != nil {
		t.Fatal(err)
	}

	input := event.Event{
		Payload: []byte("hello"),
	}

	var output []event.Event

	err = pipeline.Process(
		t.Context(),
		input,
		func(ev event.Event) error {
			output = append(output, ev)
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(output) != 1 {
		t.Fatalf(
			"output count = %d, want 1",
			len(output),
		)
	}

	if !output[0].Equal(input) {
		t.Fatal("passthrough modified event")
	}
}

func TestBuildPipelineWithTransformer(t *testing.T) {
	options := DirectionOptions{
		PipelineStepFactory: func(
			seed int64,
		) ([]engine.PipelineStep, error) {
			transformer, err := duplicate.New(
				1.0,
				seed,
			)
			if err != nil {
				return nil, err
			}

			return []engine.PipelineStep{{Transformer: transformer}}, nil
		},
	}

	pipeline, err := buildPipeline(
		UpstreamToDownstream,
		options,
		42,
	)
	if err != nil {
		t.Fatal(err)
	}

	input := event.Event{
		Payload: []byte("notification"),
	}

	var output []event.Event

	err = pipeline.Process(
		t.Context(),
		input,
		func(ev event.Event) error {
			output = append(output, ev)
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(output) != 2 {
		t.Fatalf(
			"output count = %d, want 2",
			len(output),
		)
	}

	for _, ev := range output {
		if !ev.Equal(input) {
			t.Fatal("unexpected transformed event")
		}
	}
}

func TestBuildPipelineFactoryError(t *testing.T) {
	expectedErr := errors.New("factory failure")

	options := DirectionOptions{
		PipelineStepFactory: func(
			seed int64,
		) ([]engine.PipelineStep, error) {
			return nil, expectedErr
		},
	}

	_, err := buildPipeline(
		DownstreamToUpstream,
		options,
		42,
	)

	if !errors.Is(err, expectedErr) {
		t.Fatalf(
			"expected factory error, got %v",
			err,
		)
	}
}

func TestBuildPipelineRejectsNilTransformer(
	t *testing.T,
) {
	options := DirectionOptions{
		PipelineStepFactory: func(
			seed int64,
		) ([]engine.PipelineStep, error) {
			return []engine.PipelineStep{{Transformer: nil}}, nil
		},
	}

	_, err := buildPipeline(
		UpstreamToDownstream,
		options,
		42,
	)

	if err == nil {
		t.Fatal("expected nil transformer error")
	}
}

func TestProxyBuildsIndependentTransformers(
	t *testing.T,
) {
	var instances []engine.Transformer

	factory := func(
		seed int64,
	) ([]engine.PipelineStep, error) {
		transformer, err := duplicate.New(
			1.0,
			seed,
		)
		if err != nil {
			return nil, err
		}

		instances = append(
			instances,
			transformer,
		)

		return []engine.PipelineStep{{Transformer: transformer}}, nil
	}

	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.DownstreamToUpstream.PipelineStepFactory =
		factory

	options.UpstreamToDownstream.PipelineStepFactory =
		factory

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	if len(instances) != 2 {
		t.Fatalf(
			"factory calls = %d, want 2",
			len(instances),
		)
	}

	if instances[0] == instances[1] {
		t.Fatal("directions share transformer state")
	}

	if proxy.downstreamToUpstreamPipeline ==
		proxy.upstreamToDownstreamPipeline {
		t.Fatal("directions share Pipeline")
	}
}

func TestProxyRejectsInvalidPipeline(t *testing.T) {
	expectedErr := errors.New(
		"invalid transformer configuration",
	)

	options := validOptions()

	options.DownstreamToUpstream.PipelineStepFactory =
		func(seed int64) ([]engine.PipelineStep, error) {
			return nil, expectedErr
		}

	proxy, err := New(
		context.Background(),
		options,
	)

	if proxy != nil {
		_ = proxy.Close()
		t.Fatal("expected nil Proxy")
	}

	if !errors.Is(err, expectedErr) {
		t.Fatalf(
			"expected factory error, got %v",
			err,
		)
	}
}
