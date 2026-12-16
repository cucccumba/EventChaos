package runner

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/cucccumba/eventchaos/internal/scenario"
)

func RunFile(
	ctx context.Context,
	path string,
	output io.Writer,
) (Result, error) {
	return RunFileWithOptions(
		ctx,
		path,
		output,
		Options{},
	)
}

func RunFileWithOptions(
	ctx context.Context,
	path string,
	output io.Writer,
	options Options,
) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	definition, err := scenario.Load(path)
	if err != nil {
		return Result{}, err
	}

	return RunWithOptions(
		ctx,
		definition,
		output,
		options,
	)
}

func Run(
	ctx context.Context,
	definition *scenario.Scenario,
	output io.Writer,
) (Result, error) {
	return RunWithOptions(
		ctx,
		definition,
		output,
		Options{},
	)
}

func RunWithOptions(
	ctx context.Context,
	definition *scenario.Scenario,
	output io.Writer,
	options Options,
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

	return ExecuteWithOptions(
		ctx,
		cfg,
		output,
		options,
	)
}

func Execute(
	ctx context.Context,
	cfg *scenario.ValidatedScenario,
	output io.Writer,
) (Result, error) {
	return ExecuteWithOptions(
		ctx,
		cfg,
		output,
		Options{},
	)
}

func ExecuteWithOptions(
	ctx context.Context,
	cfg *scenario.ValidatedScenario,
	output io.Writer,
	options Options,
) (Result, error) {
	if cfg == nil {
		return Result{}, errors.New(
			"validated scenario is nil",
		)
	}

	result := Result{
		ScenarioName: cfg.Name,
		Seed:         cfg.Seed,
		Mode:         ModeStreaming,
	}

	if cfg.Proxy != nil {
		result.Mode = ModeProxy
	}

	if err := ctx.Err(); err != nil {
		return result, err
	}

	if result.Mode == ModeProxy {
		return executeProxy(ctx, cfg, result, options)
	}

	return executeStreaming(
		ctx,
		cfg,
		output,
		result,
	)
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
