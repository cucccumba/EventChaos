package websocket

import (
	"errors"
	"fmt"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func ValidateSink(
	parameters map[string]any,
) (SinkConfig, error) {
	cfg := SinkConfig{SinkOptions: transport.DefaultSinkOptions()}

	if err := params.ValidateParams(
		parameters,
		"listen_address",
		"path",
		"accept_timeout",
		"write_timeout",
		"read_header_timeout",
		"max_incoming_message_size",
		"default_message_type",
		"origin_patterns",
		"tls",
	); err != nil {
		return cfg, err
	}

	var err error

	cfg.ListenAddress, err = params.StringParam(
		parameters,
		"listen_address",
		cfg.ListenAddress,
	)
	if err != nil {
		return cfg, err
	}

	cfg.Path, err = params.StringParam(
		parameters,
		"path",
		cfg.Path,
	)
	if err != nil {
		return cfg, err
	}

	cfg.AcceptTimeout, err = params.DurationParam(
		parameters,
		"accept_timeout",
		cfg.AcceptTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.WriteTimeout, err = params.DurationParam(
		parameters,
		"write_timeout",
		cfg.WriteTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.ReadHeaderTimeout, err = params.DurationParam(
		parameters,
		"read_header_timeout",
		cfg.ReadHeaderTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxIncomingMessageSize, err = params.Int64Param(
		parameters,
		"max_incoming_message_size",
		cfg.MaxIncomingMessageSize,
	)
	if err != nil {
		return cfg, err
	}

	if _, ok := parameters["default_message_type"]; ok {
		value, err := params.StringParam(parameters, "default_message_type", "")
		if err != nil {
			return cfg, err
		}
		switch MessageType(value) {
		case MessageText:
			cfg.DefaultMessageType = ws.MessageText
		case MessageBinary:
			cfg.DefaultMessageType = ws.MessageBinary
		default:
			return cfg, errors.New("default_message_type must be text or binary")
		}
	}

	cfg.OriginPatterns, err = params.StringListParam(
		parameters,
		"origin_patterns",
	)
	if err != nil {
		return cfg, err
	}

	if _, exists := parameters["tls"]; exists {
		tlsParams, err := params.MapParam(
			parameters, "tls",
		)
		if err != nil {
			return cfg, err
		}

		tls, err := tlsconfig.ValidateServer(
			tlsParams,
		)
		if err != nil {
			return cfg, fmt.Errorf("tls: %w", err)
		}

		cfg.TLS = &tls
	}

	return cfg, cfg.Validate()
}

func (c SinkConfig) Validate() error {
	if err := c.SinkOptions.Validate(); err != nil {
		return err
	}
	if c.TLS != nil {
		if err := c.TLS.Validate(); err != nil {
			return fmt.Errorf("tls: %w", err)
		}
	}

	return nil
}
