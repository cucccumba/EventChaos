package factory

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/scenario"
	wssink "github.com/cucccumba/eventchaos/internal/sink/websocket"
)

func buildWebSocketSink(
	ctx context.Context,
	cfg scenario.WebSocketSinkConfig,
) (engine.Sink, CleanupFunc, error) {
	var tlsConfig *tls.Config

	if cfg.TLS != nil {
		var err error

		tlsConfig, err = buildServerTLS(cfg.TLS)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"build server TLS configuration: %w",
				err,
			)
		}
	}

	options := wssink.Options{SinkOptions: cfg.SinkOptions, TLSConfig: tlsConfig}

	sink, err := wssink.New(ctx, options)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"initialize websocket sink: %w",
			err,
		)
	}

	return sink, sink.Close, nil
}
