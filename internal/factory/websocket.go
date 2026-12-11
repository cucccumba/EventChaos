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

	options := websocket.Options{
		URL:            cfg.URL,
		MaxMessageSize: cfg.MaxMessageSize,
		Headers:        headers,

		ConnectTimeout:        cfg.ConnectTimeout,
		InitializationTimeout: cfg.InitializationTimeout,

		Reconnect: websocket.ReconnectOptions{
			Enabled:      cfg.Reconnect.Enabled,
			InitialDelay: cfg.Reconnect.InitialDelay,
			MaxDelay:     cfg.Reconnect.MaxDelay,
			MaxAttempts:  cfg.Reconnect.MaxAttempts,
			Jitter:       cfg.Reconnect.Jitter,
		},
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
