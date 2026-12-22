package factory

import (
	"fmt"
	"math/rand"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/scenario"
	"github.com/cucccumba/eventchaos/internal/transform/drop"
	"github.com/cucccumba/eventchaos/internal/transform/duplicate"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
	"github.com/cucccumba/eventchaos/internal/transform/sync_delay"
)

func BuildTransformers(
	configs []scenario.TransformerConfig,
	seed int64,
) ([]engine.Transformer, error) {
	rng := rand.New(rand.NewSource(seed))

	transformers := make(
		[]engine.Transformer,
		0,
		len(configs),
	)

	for i, cfg := range configs {
		transformer, err := buildTransformer(
			cfg,
			rng.Int63(),
		)
		if err != nil {
			return nil, fmt.Errorf(
				"build transformer %d (%T): %w",
				i,
				cfg,
				err,
			)
		}

		transformers = append(transformers, transformer)
	}

	return transformers, nil
}

func buildTransformer(
	cfg scenario.TransformerConfig,
	seed int64,
) (engine.Transformer, error) {
	switch c := cfg.(type) {
	case scenario.DuplicateConfig:
		return duplicate.New(
			c.Probability,
			seed,
		)

	case scenario.DropConfig:
		return drop.New(
			c.Probability,
			seed,
		)

	case scenario.ReorderConfig:
		return reorder.NewWithFlushTimeout(
			c.Window,
			seed,
			c.FlushTimeout,
		)

	case scenario.SyncDelayConfig:
		return sync_delay.New(
			c.Probability,
			c.MinDelay,
			c.MaxDelay,
			seed,
		)

	default:
		return nil, fmt.Errorf(
			"unsupported transformer config: %T",
			cfg,
		)
	}
}

func BuildPipelineSteps(
	configs []scenario.TransformerStepConfig,
	seed int64,
) ([]engine.PipelineStep, error) {
	rng := rand.New(rand.NewSource(seed))

	steps := make(
		[]engine.PipelineStep,
		0,
		len(configs),
	)

	for i, cfg := range configs {
		transformer, err := buildTransformer(
			cfg.Transformer,
			rng.Int63(),
		)
		if err != nil {
			return nil, fmt.Errorf(
				"build transformer %d (%T): %w",
				i,
				cfg.Transformer,
				err,
			)
		}

		step := engine.PipelineStep{
			Transformer: transformer,
		}

		if cfg.Matcher != nil {
			step.Matcher, err = BuildEventMatcher(
				cfg.Matcher,
			)
			if err != nil {
				return nil, fmt.Errorf(
					"build transformer %d matcher: %w",
					i, err,
				)
			}
		}

		steps = append(steps, step)
	}

	return steps, nil
}
