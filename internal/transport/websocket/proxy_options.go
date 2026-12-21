package websocket

import (
	"fmt"
	"time"
)

const (
	DefaultProxyDrainTimeout = 5 * time.Second

	DefaultProxyMaxHeaderBytes = 64 * 1024

	DefaultProxyHandshakeWriteTimeout = 5 * time.Second
)

type ProxyOptions struct {
	Upstream   ProxyUpstreamOptions
	Downstream ProxyDownstreamOptions
	// DrainTimeout bounds forwarding after a peer sends close code 1000.
	// Zero uses the default timeout.
	DrainTimeout time.Duration
}

type ProxyUpstreamOptions struct {
	URL string

	// ForwardHeaders is an explicit allowlist of
	// downstream request headers sent upstream.
	// Static Headers take precedence.
	ForwardHeaders []string

	ConnectTimeout time.Duration
	WriteTimeout   time.Duration
	MaxMessageSize int64

	ReadBuffer ReadBufferLimits
}

type ProxyDownstreamOptions struct {
	ServerOptions
	MaxMessageSize int64

	ReadBuffer ReadBufferLimits

	// Subprotocols contains the supported WebSocket
	// application protocols in server preference order.
	Subprotocols []string

	// RequireSubprotocol rejects downstream requests
	// that do not offer a supported subprotocol.
	RequireSubprotocol bool

	// MaxHeaderBytes limits downstream HTTP request headers.
	MaxHeaderBytes int

	// HandshakeWriteTimeout bounds writing HTTP handshake
	// responses before the connection is hijacked.
	HandshakeWriteTimeout time.Duration
}

func DefaultProxyOptions() ProxyOptions {
	server := DefaultServerOptions()
	server.AcceptTimeout = 60 * time.Second

	return ProxyOptions{
		DrainTimeout: DefaultProxyDrainTimeout,
		Upstream: ProxyUpstreamOptions{
			ConnectTimeout: 10 * time.Second,
			WriteTimeout:   10 * time.Second,
			MaxMessageSize: 16 * 1024,
			ReadBuffer:     defaultReadBuffer(),
		},
		Downstream: ProxyDownstreamOptions{
			ServerOptions:         server,
			MaxMessageSize:        16 * 1024,
			ReadBuffer:            defaultReadBuffer(),
			MaxHeaderBytes:        DefaultProxyMaxHeaderBytes,
			HandshakeWriteTimeout: DefaultProxyHandshakeWriteTimeout,
		},
	}
}

func defaultReadBuffer() ReadBufferLimits {
	return ReadBufferLimits{
		MaxEvents: DefaultReadBufferEvents,
		MaxBytes:  DefaultReadBufferBytes,
	}
}

func (o ProxyOptions) Validate(hasTLS bool) error {
	if o.DrainTimeout < 0 {
		return fmt.Errorf("drain timeout must be non-negative")
	}
	if err := o.Upstream.Validate(hasTLS); err != nil {
		return fmt.Errorf("upstream: %w", err)
	}

	if err := o.Downstream.Validate(); err != nil {
		return fmt.Errorf("downstream: %w", err)
	}

	return nil
}

func (o ProxyUpstreamOptions) Validate(hasTLS bool) error {
	parsed, err := parseWebSocketURL(o.URL, hasTLS)
	if err != nil {
		return err
	}
	if parsed.Fragment != "" {
		return fmt.Errorf("websocket URL must not contain a fragment")
	}
	if o.ConnectTimeout <= 0 {
		return fmt.Errorf(
			"connect timeout must be positive",
		)
	}

	if o.WriteTimeout <= 0 {
		return fmt.Errorf(
			"write timeout must be positive",
		)
	}

	if o.MaxMessageSize <= 0 {
		return fmt.Errorf(
			"maximum message size must be positive",
		)
	}

	if err := o.ReadBuffer.Validate(); err != nil {
		return fmt.Errorf("read buffer: %w", err)
	}

	if err := validateForwardHeaders(o.ForwardHeaders); err != nil {
		return fmt.Errorf("forward headers: %w", err)
	}

	return nil
}

func (o ProxyDownstreamOptions) Validate() error {
	if err := o.ServerOptions.Validate(); err != nil {
		return err
	}

	// Unlike the sink, the proxy requires bounded accepts and writes.
	if o.AcceptTimeout == 0 {
		return fmt.Errorf(
			"accept timeout must be positive",
		)
	}

	if o.WriteTimeout == 0 {
		return fmt.Errorf(
			"write timeout must be positive",
		)
	}

	if o.MaxMessageSize <= 0 {
		return fmt.Errorf(
			"maximum message size must be positive",
		)
	}

	if err := o.ReadBuffer.Validate(); err != nil {
		return fmt.Errorf("read buffer: %w", err)
	}

	if err := validateSubprotocols(o.Subprotocols); err != nil {
		return fmt.Errorf("subprotocols: %w", err)
	}

	if o.RequireSubprotocol && len(o.Subprotocols) == 0 {
		return fmt.Errorf(
			"required subprotocol needs at least one supported protocol",
		)
	}

	if o.MaxHeaderBytes < 0 {
		return fmt.Errorf(
			"maximum header bytes must be non-negative",
		)
	}

	if o.HandshakeWriteTimeout < 0 {
		return fmt.Errorf(
			"handshake write timeout must be non-negative",
		)
	}

	return nil
}
