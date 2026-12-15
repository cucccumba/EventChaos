package websocket

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/engine"
)

// TransformerFactory must create fresh transformer instances
// on every invocation.
type TransformerFactory func(
	seed int64,
) ([]engine.Transformer, error)

type DirectionOptions struct {
	TransformerFactory TransformerFactory
}

func buildPipeline(
	direction Direction,
	options DirectionOptions,
	seed int64,
) (*engine.Pipeline, error) {
	if options.TransformerFactory == nil {
		return engine.NewPipeline(), nil
	}

	transformers, err :=
		options.TransformerFactory(seed)

	if err != nil {
		return nil, fmt.Errorf(
			"%s: build transformers: %w",
			direction,
			err,
		)
	}

	for i, transformer := range transformers {
		if transformer == nil {
			return nil, fmt.Errorf(
				"%s: transformer %d is nil",
				direction,
				i,
			)
		}
	}

	return engine.NewPipeline(
		transformers...,
	), nil
}
