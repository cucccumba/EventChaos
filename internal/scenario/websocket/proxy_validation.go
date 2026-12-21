package websocket

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func ValidateProxy(
	parameters map[string]any,
) (ProxyConfig, error) {
	var cfg ProxyConfig

	defaults := transport.DefaultProxyOptions()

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

	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = defaults.DrainTimeout
	}

	shared := transport.ProxyOptions{
		DrainTimeout: cfg.DrainTimeout,
		Upstream:     cfg.Upstream.ProxyUpstreamOptions,
		Downstream:   cfg.Downstream.ProxyDownstreamOptions,
	}
	return cfg, shared.Validate(cfg.Upstream.TLS != nil)
}

func validateProxyUpstream(
	parameters map[string]any,
	defaults transport.ProxyUpstreamOptions,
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
		"tls",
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

	cfg.Headers, err = params.StringMapParam(
		parameters, "headers",
	)
	if err != nil {
		return cfg, err
	}

	if err := transport.ValidateProxyStaticHeaders(cfg.Headers); err != nil {
		return cfg, fmt.Errorf("headers: %w", err)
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

	cfg.TLS, err = validateProxyUpstreamTLS(
		parameters,
	)
	if err != nil {
		return cfg, fmt.Errorf("tls: %w", err)
	}

	return cfg, nil
}

func validateProxyDownstream(
	parameters map[string]any,
	defaults transport.ProxyDownstreamOptions,
) (ProxyDownstreamConfig, error) {
	var cfg ProxyDownstreamConfig
	var err error
	cfg.ServerOptions, err = parseServerOptions(parameters, defaults.ServerOptions,
		"handshake_write_timeout", "max_message_size", "max_header_bytes",
		"read_buffer", "subprotocols", "require_subprotocol",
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

	cfg.TLS, err = validateProxyDownstreamTLS(
		parameters,
	)
	if err != nil {
		return cfg, fmt.Errorf("tls: %w", err)
	}
	return cfg, nil
}

func validateProxyUpstreamTLS(
	parameters map[string]any,
) (*tlsconfig.Config, error) {
	if _, exists := parameters["tls"]; !exists {
		return nil, nil
	}

	raw, err := params.MapParam(
		parameters,
		"tls",
	)
	if err != nil {
		return nil, err
	}

	cfg, err := tlsconfig.Validate(raw)
	if err != nil {
		return nil, err
	}

	return &cfg, nil
}

func validateProxyDownstreamTLS(
	parameters map[string]any,
) (*tlsconfig.ServerConfig, error) {
	if _, exists := parameters["tls"]; !exists {
		return nil, nil
	}

	raw, err := params.MapParam(
		parameters,
		"tls",
	)
	if err != nil {
		return nil, err
	}

	cfg, err := tlsconfig.ValidateServer(raw)
	if err != nil {
		return nil, err
	}

	return &cfg, nil
}
