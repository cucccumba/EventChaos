package websocket

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func ValidateSink(
	parameters map[string]any,
) (SinkConfig, error) {
	var cfg SinkConfig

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
		DefaultSinkListenAddress,
	)
	if err != nil {
		return cfg, err
	}

	cfg.Path, err = params.StringParam(
		parameters,
		"path",
		DefaultSinkPath,
	)
	if err != nil {
		return cfg, err
	}

	cfg.AcceptTimeout, err = params.DurationParam(
		parameters,
		"accept_timeout",
		DefaultSinkAcceptTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.WriteTimeout, err = params.DurationParam(
		parameters,
		"write_timeout",
		DefaultSinkWriteTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.ReadHeaderTimeout, err = params.DurationParam(
		parameters,
		"read_header_timeout",
		DefaultSinkReadHeaderTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxIncomingMessageSize, err = params.Int64Param(
		parameters,
		"max_incoming_message_size",
		DefaultSinkMaxIncomingMessageSize,
	)
	if err != nil {
		return cfg, err
	}

	cfg.DefaultMessageType, err = params.StringParam(
		parameters,
		"default_message_type",
		string(MessageText),
	)
	if err != nil {
		return cfg, err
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
	_, port, err := net.SplitHostPort(
		c.ListenAddress,
	)
	if err != nil {
		return errors.New(
			"listen_address must use host:port format",
		)
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil ||
		portNumber < 0 ||
		portNumber > 65535 {
		return errors.New("invalid listen port")
	}

	if !strings.HasPrefix(c.Path, "/") ||
		strings.ContainsAny(c.Path, "?# \t\r\n{}%") {
		return errors.New("invalid websocket path")
	}

	if c.AcceptTimeout < 0 {
		return errors.New(
			"accept_timeout must not be negative",
		)
	}

	if c.WriteTimeout < 0 {
		return errors.New(
			"write_timeout must not be negative",
		)
	}

	if c.ReadHeaderTimeout <= 0 {
		return errors.New(
			"read_header_timeout must be positive",
		)
	}

	if c.MaxIncomingMessageSize <= 0 {
		return errors.New(
			"max_incoming_message_size must be positive",
		)
	}

	switch MessageType(c.DefaultMessageType) {
	case MessageText, MessageBinary:

	default:
		return errors.New(
			"default_message_type must be text or binary",
		)
	}

	if err := transport.ValidateOriginPatterns(
		c.OriginPatterns,
	); err != nil {
		return fmt.Errorf("origin_patterns: %w", err)
	}

	if c.TLS != nil {
		if err := c.TLS.Validate(); err != nil {
			return fmt.Errorf("tls: %w", err)
		}
	}

	return nil
}
