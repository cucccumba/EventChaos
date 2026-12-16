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

	upstreamTLS, err := buildClientTLS(
		cfg.Upstream.TLS,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"build upstream TLS configuration: %w",
			err,
		)
	}

	downstreamTLS, err := buildServerTLS(
		cfg.Downstream.TLS,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"build downstream TLS configuration: %w",
			err,
		)
	}

	options.Upstream.TLSConfig = upstreamTLS
	options.Downstream.TLSConfig = downstreamTLS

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
