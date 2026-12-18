package runner

import (
	"context"
	"errors"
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
	durationLimit := fmt.Errorf("scenario execution duration limit reached: %w", context.DeadlineExceeded)
	if cfg.MaxDuration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, cfg.MaxDuration, durationLimit)
		defer cancel()
	}

	finish := func(err error) (Result, error) {
		if errors.Is(err, context.DeadlineExceeded) && context.Cause(ctx) == durationLimit {
			result.Stats.TerminationReason = engine.MaxDuration
			return result, nil
		}
		return result, err
	}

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
		return finish(fmt.Errorf(
			"build sink: %w",
			err,
		))
	}

	defer func() {
		err = joinCleanupError(
			err,
			"sink",
			closeSink(),
		)
	}()

	if err := waitForSink(ctx, sink); err != nil {
		return finish(fmt.Errorf(
			"wait for sink readiness: %w",
			err,
		))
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
		return finish(fmt.Errorf(
			"build source: %w",
			executionError(ctx, err),
		))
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

	limits := engine.EventLimits{
		MaxInputEvents:     cfg.MaxInputEvents,
		MaxPublishedEvents: cfg.MaxPublishedEvents,
	}
	result.Stats, err = executor.RunWithLimits(ctx, limits)
	return finish(executionError(ctx, err))
}
