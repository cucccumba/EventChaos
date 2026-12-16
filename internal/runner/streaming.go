package runner

import (
	"context"
	"fmt"
	"io"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/factory"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func executeStreaming(
	ctx context.Context,
	cfg *scenario.ValidatedScenario,
	output io.Writer,
	result Result,
) (_ Result, err error) {
	transformers, err := factory.BuildTransformers(
		cfg.Transforms,
		cfg.Seed,
	)
	if err != nil {
		return result, err
	}

	sink, closeSink, err := factory.BuildSink(
		ctx,
		cfg.Sink,
		output,
	)
	if err != nil {
		return result, fmt.Errorf(
			"build sink: %w",
			err,
		)
	}

	defer func() {
		err = joinCleanupError(
			err,
			"sink",
			closeSink(),
		)
	}()

	if err := waitForSink(ctx, sink); err != nil {
		return result, fmt.Errorf(
			"wait for sink readiness: %w",
			err,
		)
	}

	if reporter, ok := sink.(clientErrorReporter); ok {
		var cancel context.CancelCauseFunc

		ctx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)

		go func() {
			select {
			case err := <-reporter.ClientErrors():
				cancel(err)

			case <-ctx.Done():
			}
		}()
	}

	source, closeSource, err := factory.BuildSource(
		ctx,
		cfg.Source,
	)
	if err != nil {
		return result, fmt.Errorf(
			"build source: %w",
			executionError(ctx, err),
		)
	}

	defer func() {
		err = joinCleanupError(
			err,
			"source",
			closeSource(),
		)
	}()

	pipeline := engine.NewPipeline(
		transformers...,
	)

	executor := engine.New(
		source,
		pipeline,
		sink,
	)

	result.Stats, err = executor.Run(ctx)

	return result, executionError(ctx, err)
}
