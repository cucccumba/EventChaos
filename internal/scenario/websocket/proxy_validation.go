package websocket

import (
	"errors"
	"fmt"

	runtimeproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
	"github.com/cucccumba/eventchaos/internal/scenario/params"
)

func ValidateProxy(
	parameters map[string]any,
) (ProxyConfig, error) {
	var cfg ProxyConfig

	defaults := runtimeproxy.DefaultOptions()

	upstream, err := params.MapParam(
		parameters,
		"upstream",
	)
	if err != nil {
		return cfg, err
	}

	downstream, err := params.MapParam(
		parameters,
		"downstream",
	)
	if err != nil {
		return cfg, err
	}

	cfg.DrainTimeout, err = params.DurationParam(
		parameters,
		"drain_timeout",
		defaults.DrainTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.Upstream, err = validateProxyUpstream(
		upstream,
		defaults.Upstream,
	)
	if err != nil {
		return cfg, fmt.Errorf("upstream: %w", err)
	}

	cfg.Downstream, err = validateProxyDownstream(
		downstream,
		defaults.Downstream,
	)
	if err != nil {
		return cfg, fmt.Errorf("downstream: %w", err)
	}

	if cfg.DrainTimeout < 0 {
		return cfg, errors.New(
			"drain_timeout must be non-negative",
		)
	}

	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = defaults.DrainTimeout
	}

	return cfg, cfg.RuntimeOptions().Validate()
}

func validateProxyUpstream(
	parameters map[string]any,
	defaults runtimeproxy.UpstreamOptions,
) (ProxyUpstreamConfig, error) {
	var cfg ProxyUpstreamConfig

	if err := params.ValidateParams(
		parameters,
		"url",
		"headers",
		"forward_headers",
		"connect_timeout",
		"write_timeout",
		"max_message_size",
		"read_buffer",
	); err != nil {
		return cfg, err
	}

	var err error

	cfg.URL, err = params.StringParam(
		parameters, "url", "",
	)
	if err != nil {
		return cfg, err
	}

	if err := validateWebSocketURL(cfg.URL); err != nil {
		return cfg, err
	}

	cfg.Headers, err = params.StringMapParam(
		parameters, "headers",
	)
	if err != nil {
		return cfg, err
	}

	if err := validateWebSocketHeaders(
		cfg.Headers,
	); err != nil {
		return cfg, err
	}

	cfg.ForwardHeaders, err = params.StringListParam(
		parameters, "forward_headers",
	)
	if err != nil {
		return cfg, err
	}

	cfg.ConnectTimeout, err = params.DurationParam(
		parameters,
		"connect_timeout",
		defaults.ConnectTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.WriteTimeout, err = params.DurationParam(
		parameters,
		"write_timeout",
		defaults.WriteTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxMessageSize, err = params.Int64Param(
		parameters,
		"max_message_size",
		defaults.MaxMessageSize,
	)
	if err != nil {
		return cfg, err
	}

	buffer, err := params.MapParam(
		parameters,
		"read_buffer",
	)
	if err != nil {
		return cfg, err
	}

	cfg.ReadBuffer, err = validateReadBuffer(buffer)
	if err != nil {
		return cfg, fmt.Errorf("read_buffer: %w", err)
	}

	return cfg, nil
}

func validateProxyDownstream(
	parameters map[string]any,
	defaults runtimeproxy.DownstreamOptions,
) (ProxyDownstreamConfig, error) {
	var cfg ProxyDownstreamConfig

	if err := params.ValidateParams(
		parameters,
		"listen_address",
		"path",
		"accept_timeout",
		"read_header_timeout",
		"handshake_write_timeout",
		"write_timeout",
		"max_message_size",
		"max_header_bytes",
		"read_buffer",
		"origin_patterns",
		"subprotocols",
		"require_subprotocol",
	); err != nil {
		return cfg, err
	}

	var err error

	cfg.ListenAddress, err = params.StringParam(
		parameters,
		"listen_address",
		defaults.ListenAddress,
	)
	if err != nil {
		return cfg, err
	}

	cfg.Path, err = params.StringParam(
		parameters,
		"path",
		defaults.Path,
	)
	if err != nil {
		return cfg, err
	}

	cfg.AcceptTimeout, err = params.DurationParam(
		parameters,
		"accept_timeout",
		defaults.AcceptTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.ReadHeaderTimeout, err = params.DurationParam(
		parameters,
		"read_header_timeout",
		defaults.ReadHeaderTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.HandshakeWriteTimeout, err = params.DurationParam(
		parameters,
		"handshake_write_timeout",
		defaults.HandshakeWriteTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.WriteTimeout, err = params.DurationParam(
		parameters,
		"write_timeout",
		defaults.WriteTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxMessageSize, err = params.Int64Param(
		parameters,
		"max_message_size",
		defaults.MaxMessageSize,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxHeaderBytes, err = params.IntParam(
		parameters,
		"max_header_bytes",
		defaults.MaxHeaderBytes,
	)
	if err != nil {
		return cfg, err
	}

	buffer, err := params.MapParam(
		parameters,
		"read_buffer",
	)
	if err != nil {
		return cfg, err
	}

	cfg.ReadBuffer, err = validateReadBuffer(buffer)
	if err != nil {
		return cfg, fmt.Errorf("read_buffer: %w", err)
	}

	cfg.OriginPatterns, err = params.StringListParam(
		parameters,
		"origin_patterns",
	)
	if err != nil {
		return cfg, err
	}

	cfg.Subprotocols, err = params.StringListParam(
		parameters,
		"subprotocols",
	)
	if err != nil {
		return cfg, err
	}

	cfg.RequireSubprotocol, err = params.BoolParam(
		parameters,
		"require_subprotocol",
		false,
	)
	if err != nil {
		return cfg, err
	}

	if cfg.MaxHeaderBytes == 0 {
		cfg.MaxHeaderBytes = defaults.MaxHeaderBytes
	}

	if cfg.HandshakeWriteTimeout == 0 {
		cfg.HandshakeWriteTimeout =
			defaults.HandshakeWriteTimeout
	}

	return cfg, nil
}
