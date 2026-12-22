package factory

import (
	"context"

	"fmt"
	"net/http"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/scenario"
	"github.com/cucccumba/eventchaos/internal/source/websocket"
)

func buildWebSocketSource(
	ctx context.Context,
	cfg scenario.WebSocketSourceConfig,
) (engine.Source, CleanupFunc, error) {
	headers := make(http.Header, len(cfg.Headers))

	for key, value := range cfg.Headers {
		headers.Set(key, value)
	}

	tlsConfig, err := buildClientTLS(cfg.TLS)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"build TLS configuration: %w",
			err,
		)
	}

	initialization, err := buildWebSocketInitialization(
		cfg.Initialization,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"build initialization: %w",
			err,
		)
	}

	options := websocket.Options{
		SourceOptions:  cfg.SourceOptions,
		Headers:        headers,
		TLSConfig:      tlsConfig,
		Initialization: initialization,
	}

	source, err := websocket.New(
		ctx,
		options,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"initialize websocket source: %w",
			err,
		)
	}

	return source, source.Close, nil
}
