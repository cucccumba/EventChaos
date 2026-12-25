package factory

import (
	"context"
	"fmt"
	"net/http"
	"slices"

	"github.com/cucccumba/eventchaos/internal/engine"
	runtimeproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func buildPipelineStepFactory(
	configs []scenario.TransformerStepConfig,
) runtimeproxy.PipelineStepFactory {
	if len(configs) == 0 {
		return nil
	}

	configs = slices.Clone(configs)

	for i := range configs {
		if configs[i].Schedule != nil {
			cfg := *configs[i].Schedule
			configs[i].Schedule = &cfg
		}
	}

	return func(seed int64) ([]engine.PipelineStep, error) {
		return BuildPipelineSteps(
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
	options, err := buildWebSocketProxyOptions(cfg, seed)
	if err != nil {
		return nil, nil, err
	}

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

func buildWebSocketProxyOptions(
	cfg scenario.WebSocketProxyConfig,
	seed int64,
) (runtimeproxy.Options, error) {
	var options runtimeproxy.Options

	upstreamTLS, err := buildClientTLS(
		cfg.Upstream.TLS,
	)
	if err != nil {
		return options, fmt.Errorf(
			"build upstream TLS configuration: %w",
			err,
		)
	}

	downstreamTLS, err := buildServerTLS(
		cfg.Downstream.TLS,
	)
	if err != nil {
		return options, fmt.Errorf(
			"build downstream TLS configuration: %w",
			err,
		)
	}

	options.Seed = seed
	options.DrainTimeout = cfg.DrainTimeout
	options.Upstream.ProxyUpstreamOptions = cfg.Upstream.ProxyUpstreamOptions
	options.Upstream.ForwardHeaders = slices.Clone(cfg.Upstream.ForwardHeaders)
	options.Upstream.Headers = make(http.Header, len(cfg.Upstream.Headers))
	for name, value := range cfg.Upstream.Headers {
		options.Upstream.Headers.Set(name, value)
	}
	options.Upstream.TLSConfig = upstreamTLS

	options.Downstream.ProxyDownstreamOptions = cfg.Downstream.ProxyDownstreamOptions
	options.Downstream.OriginPatterns = slices.Clone(cfg.Downstream.OriginPatterns)
	options.Downstream.Subprotocols = slices.Clone(cfg.Downstream.Subprotocols)
	options.Downstream.TLSConfig = downstreamTLS

	options.DownstreamToUpstream.PipelineStepFactory =
		buildPipelineStepFactory(
			cfg.DownstreamToUpstream.Transforms,
		)

	options.UpstreamToDownstream.PipelineStepFactory =
		buildPipelineStepFactory(
			cfg.UpstreamToDownstream.Transforms,
		)

	return options, nil
}
