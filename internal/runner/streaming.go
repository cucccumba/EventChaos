package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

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
	started := time.Now()
	durationLimit := fmt.Errorf("scenario execution duration limit reached: %w", context.DeadlineExceeded)
	if cfg.MaxDuration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, cfg.MaxDuration, durationLimit)
		defer cancel()
	}

	finish := func(err error) (Result, error) {
		if errors.Is(err, durationLimit) {
			result.Stats.TerminationReason = engine.MaxDuration
			return result, nil
		}
		return result, err
	}

	setupFailed := func(err error) (Result, error) {
		result.InitializationDuration = time.Since(started)
		return finish(err)
	}

	steps, err := factory.BuildPipelineSteps(
		cfg.Transforms,
		cfg.Seed,
	)
	if err != nil {
		return setupFailed(err)
	}

	pipeline, err := engine.NewPipelineWithSteps(
		steps...,
	)
	if err != nil {
		return setupFailed(err)
	}

	sink, closeSink, err := factory.BuildSink(
		ctx,
		cfg.Sink,
		output,
	)
	if err != nil {
		return setupFailed(fmt.Errorf(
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
		return setupFailed(fmt.Errorf(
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
		return setupFailed(fmt.Errorf(
			"build source: %w",
			err,
		))
	}

	defer func() {
		err = joinCleanupError(
			err,
			"source",
			closeSource(),
		)
	}()

	executor := engine.New(
		source,
		pipeline,
		sink,
	)

	limits := engine.EventLimits{
		MaxInputEvents:     cfg.MaxInputEvents,
		MaxPublishedEvents: cfg.MaxPublishedEvents,
	}
	result.InitializationDuration = time.Since(started)
	result.Stats, err = executor.RunWithLimits(ctx, limits)
	return finish(err)
}
