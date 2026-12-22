package websocket

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/engine"
)

// PipelineStepFactory must create fresh pipeline
// steps on every invocation.
type PipelineStepFactory func(
	seed int64,
) ([]engine.PipelineStep, error)

type DirectionOptions struct {
	PipelineStepFactory PipelineStepFactory
}

func buildPipeline(
	direction Direction,
	options DirectionOptions,
	seed int64,
) (*engine.Pipeline, error) {
	if options.PipelineStepFactory == nil {
		return engine.NewPipelineWithSteps()
	}

	steps, err := options.PipelineStepFactory(seed)
	if err != nil {
		return nil, fmt.Errorf(
			"%s: build pipeline steps: %w",
			direction,
			err,
		)
	}

	pipeline, err := engine.NewPipelineWithSteps(
		steps...,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"%s: build pipeline: %w",
			direction,
			err,
		)
	}

	return pipeline, nil
}
