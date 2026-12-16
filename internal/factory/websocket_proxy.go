package factory

import (
	"context"
	"fmt"
	"slices"

	"github.com/cucccumba/eventchaos/internal/engine"
	runtimeproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func buildTransformerFactory(
	configs []scenario.TransformerConfig,
) runtimeproxy.TransformerFactory {
	if len(configs) == 0 {
		return nil
	}

	configs = slices.Clone(configs)

	return func(seed int64) ([]engine.Transformer, error) {
		return BuildTransformers(
			configs,
			seed,
		)
	}
}

func buildWebSocketProxy(
	ctx context.Context,
	cfg scenario.WebSocketProxyConfig,
	seed int64,
) (*runtimeproxy.Proxy, CleanupFunc, error) {
	options := cfg.RuntimeOptions()

	options.Seed = seed

	options.DownstreamToUpstream.TransformerFactory =
		buildTransformerFactory(
			cfg.DownstreamToUpstream.Transforms,
		)

	options.UpstreamToDownstream.TransformerFactory =
		buildTransformerFactory(
			cfg.UpstreamToDownstream.Transforms,
		)

	proxy, err := runtimeproxy.New(
		ctx,
		options,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"initialize websocket proxy: %w",
			err,
		)
	}

	return proxy, proxy.Close, nil
}
