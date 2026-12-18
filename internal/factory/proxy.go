package factory

import (
	"context"
	"fmt"

	runtimeproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func BuildProxy(
	ctx context.Context,
	cfg scenario.ProxyConfig,
	seed int64,
) (*runtimeproxy.Proxy, CleanupFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, context.Cause(ctx)
	}

	switch c := cfg.(type) {
	case scenario.WebSocketProxyConfig:
		return buildWebSocketProxy(
			ctx,
			c,
			seed,
		)

	default:
		return nil, nil, fmt.Errorf(
			"unsupported proxy config: %T",
			cfg,
		)
	}
}
