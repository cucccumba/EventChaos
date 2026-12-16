package runner

import (
	"context"
	"fmt"

	"github.com/cucccumba/eventchaos/internal/factory"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func executeProxy(
	ctx context.Context,
	cfg *scenario.ValidatedScenario,
	result Result,
	options Options,
) (Result, error) {
	proxy, cleanup, err := factory.BuildProxy(
		ctx,
		cfg.Proxy,
		cfg.Seed,
	)
	if err != nil {
		return result, fmt.Errorf(
			"build proxy: %w",
			executionError(ctx, err),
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

	stats, err := proxy.Run(ctx)

	result.ProxyStats = &stats

	return result, err
}
