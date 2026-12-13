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

func RunFile(
	ctx context.Context,
	path string,
	output io.Writer,
) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	definition, err := scenario.Load(path)
	if err != nil {
		return Result{}, err
	}

	return Run(ctx, definition, output)
}

func Run(
	ctx context.Context,
	definition *scenario.Scenario,
	output io.Writer,
) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	cfg, err := definition.Validate()
	if err != nil {
		return Result{}, fmt.Errorf(
			"validate scenario: %w", err,
		)
	}

	return Execute(ctx, cfg, output)
}

func Execute(
	ctx context.Context,
	cfg *scenario.ValidatedScenario,
	output io.Writer,
) (result Result, err error) {
	if cfg == nil {
		return result, errors.New(
			"validated scenario is nil",
		)
	}

	result.ScenarioName = cfg.Name
	result.Seed = cfg.Seed

	if err := ctx.Err(); err != nil {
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

func executionError(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return context.Cause(ctx)
	}
	return err
}

func joinCleanupError(
	runErr error,
	component string,
	cleanupErr error,
) error {
	if cleanupErr == nil {
		return runErr
	}

	return errors.Join(
		runErr,
		fmt.Errorf(
			"close %s: %w",
			component,
			cleanupErr,
		),
	)
}
