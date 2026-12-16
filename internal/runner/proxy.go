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
) (Result, error) {
	proxy, _, err := factory.BuildProxy(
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

	stats, err := proxy.Run(ctx)

	result.ProxyStats = &stats

	return result, err
}
