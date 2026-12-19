package runner

import (
	"context"
	"errors"
	"fmt"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/factory"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func executeProxy(
	ctx context.Context,
	cfg *scenario.ValidatedScenario,
	result Result,
	options Options,
) (Result, error) {
	durationLimit := fmt.Errorf("scenario execution duration limit reached: %w", context.DeadlineExceeded)
	if cfg.MaxDuration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, cfg.MaxDuration, durationLimit)
		defer cancel()
	}

	finish := func(err error) (Result, error) {
		if onlyProxyDurationLimit(err, durationLimit) {
			result.Stats.TerminationReason = engine.MaxDuration
			return result, nil
		}
		return result, err
	}

	proxy, cleanup, err := factory.BuildProxy(
		ctx,
		cfg.Proxy,
		cfg.Seed,
	)
	if err != nil {
		return finish(fmt.Errorf(
			"build proxy: %w",
			err),
		)
	}

	if options.OnProxyListening != nil {
		if err := options.OnProxyListening(
			proxy.URL(),
		); err != nil {
			return result, joinCleanupError(
				fmt.Errorf(
					"notify proxy listening: %w",
					err,
				),
				"proxy",
				cleanup(),
			)
		}
	}

	stats, err := proxy.Run(ctx, cfg.MaxInputEvents, cfg.MaxPublishedEvents)

	result.ProxyStats = &stats

	return finish(err)
}

func onlyProxyDurationLimit(err, limit error) bool {
	if err == limit {
		return true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		for _, child := range children {
			if !onlyProxyDurationLimit(child, limit) {
				return false
			}
		}
		return len(children) > 0
	}
	if cause := errors.Unwrap(err); cause != nil {
		return onlyProxyDurationLimit(cause, limit)
	}
	return false
}
