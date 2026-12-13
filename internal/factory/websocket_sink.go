package factory

import (
	"context"
	"crypto/tls"
	"fmt"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/scenario"

	wsconfig "github.com/cucccumba/eventchaos/internal/scenario/websocket"
	wssink "github.com/cucccumba/eventchaos/internal/sink/websocket"
	tlstransport "github.com/cucccumba/eventchaos/internal/transport/tls"
)

func buildWebSocketSink(
	ctx context.Context,
	cfg scenario.WebSocketSinkConfig,
) (engine.Sink, CleanupFunc, error) {
	var tlsConfig *tls.Config

	if cfg.TLS != nil {
		var err error

		tlsConfig, err = tlstransport.NewServerConfig(
			tlstransport.ServerOptions{
				CertFile:          cfg.TLS.CertFile,
				KeyFile:           cfg.TLS.KeyFile,
				ClientCAFile:      cfg.TLS.ClientCAFile,
				RequireClientCert: cfg.TLS.RequireClientCert,
			},
		)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"build server TLS configuration: %w",
				err,
			)
		}
	}

	messageType, err := buildDefaultMessageType(
		cfg.DefaultMessageType,
	)
	if err != nil {
		return nil, nil, err
	}

	options := wssink.Options{
		ListenAddress: cfg.ListenAddress,
		Path:          cfg.Path,

		AcceptTimeout:     cfg.AcceptTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,

		MaxIncomingMessageSize: cfg.MaxIncomingMessageSize,
		DefaultMessageType:     messageType,

		TLSConfig: tlsConfig,

		OriginPatterns: append(
			[]string(nil),
			cfg.OriginPatterns...,
		),
	}

	sink, err := wssink.New(ctx, options)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"initialize websocket sink: %w",
			err,
		)
	}

	return sink, sink.Close, nil
}

func buildDefaultMessageType(
	value string,
) (ws.MessageType, error) {
	switch wsconfig.MessageType(value) {
	case wsconfig.MessageText:
		return ws.MessageText, nil

	case wsconfig.MessageBinary:
		return ws.MessageBinary, nil

	default:
		return 0, fmt.Errorf(
			"unsupported default message type: %q",
			value,
		)
	}
}
