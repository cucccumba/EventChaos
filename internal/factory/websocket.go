package factory

import (
	"context"
	"crypto/tls"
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

	var tlsConfig *tls.Config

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
		URL:            cfg.URL,
		MaxMessageSize: cfg.MaxMessageSize,
		ReadBuffer:     cfg.ReadBuffer,
		Headers:        headers,

		ConnectTimeout:        cfg.ConnectTimeout,
		InitializationTimeout: cfg.InitializationTimeout,
		TLSConfig:             tlsConfig,

		Reconnect: websocket.ReconnectOptions{
			Enabled:      cfg.Reconnect.Enabled,
			InitialDelay: cfg.Reconnect.InitialDelay,
			MaxDelay:     cfg.Reconnect.MaxDelay,
			MaxAttempts:  cfg.Reconnect.MaxAttempts,
			Jitter:       cfg.Reconnect.Jitter,
		},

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
