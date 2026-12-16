package websocket

import (
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

const (
	defaultDrainTimeout = 5 * time.Second

	defaultMaxHeaderBytes = 64 * 1024

	defaultHandshakeWriteTimeout = 5 * time.Second
)

// TODO: Consider limiting concurrent downstream
// connections for non-loopback deployments.
type Options struct {
	Upstream   UpstreamOptions
	Downstream DownstreamOptions
	// DrainTimeout bounds forwarding after a peer sends close code 1000.
	// Zero uses the default timeout.
	DrainTimeout time.Duration

	Seed int64

	DownstreamToUpstream DirectionOptions
	UpstreamToDownstream DirectionOptions

	Logger *log.Logger
}

type UpstreamOptions struct {
	URL       string
	Headers   http.Header
	TLSConfig *tls.Config

	// ForwardHeaders is an explicit allowlist of
	// downstream request headers sent upstream.
	// Static Headers take precedence.
	ForwardHeaders []string

	ConnectTimeout time.Duration
	WriteTimeout   time.Duration
	MaxMessageSize int64

	ReadBuffer transport.ReadBufferLimits
}

type DownstreamOptions struct {
	ListenAddress string
	Path          string

	AcceptTimeout     time.Duration
	ReadHeaderTimeout time.Duration
	WriteTimeout      time.Duration
	MaxMessageSize    int64

	ReadBuffer transport.ReadBufferLimits

	TLSConfig      *tls.Config
	OriginPatterns []string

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

func DefaultOptions() Options {
	return Options{
		DrainTimeout: defaultDrainTimeout,
		Upstream: UpstreamOptions{
			ConnectTimeout: 10 * time.Second,
			WriteTimeout:   10 * time.Second,
			MaxMessageSize: 16 * 1024,
			ReadBuffer:     defaultReadBuffer(),
		},
		Downstream: DownstreamOptions{
			ListenAddress:         "127.0.0.1:8080",
			Path:                  "/events",
			AcceptTimeout:         60 * time.Second,
			ReadHeaderTimeout:     5 * time.Second,
			WriteTimeout:          10 * time.Second,
			MaxMessageSize:        16 * 1024,
			ReadBuffer:            defaultReadBuffer(),
			MaxHeaderBytes:        defaultMaxHeaderBytes,
			HandshakeWriteTimeout: defaultHandshakeWriteTimeout,
		},
	}
}

func defaultReadBuffer() transport.ReadBufferLimits {
	return transport.ReadBufferLimits{
		MaxEvents: transport.DefaultReadBufferEvents,
		MaxBytes:  transport.DefaultReadBufferBytes,
	}
}

func (o Options) Validate() error {
	if o.DrainTimeout < 0 {
		return fmt.Errorf("drain timeout must be non-negative")
	}
	if err := o.Upstream.Validate(); err != nil {
		return fmt.Errorf("upstream: %w", err)
	}

	if err := o.Downstream.Validate(); err != nil {
		return fmt.Errorf("downstream: %w", err)
	}

	return nil
}

func (o UpstreamOptions) Validate() error {
	parsed, err := url.Parse(o.URL)
	if err != nil {
		return fmt.Errorf("invalid websocket URL")
	}

	if parsed.Scheme != "ws" &&
		parsed.Scheme != "wss" {
		return fmt.Errorf(
			"websocket URL must use ws or wss scheme",
		)
	}

	if parsed.Hostname() == "" {
		return fmt.Errorf(
			"websocket URL must contain a host",
		)
	}

	if parsed.Fragment != "" {
		return fmt.Errorf(
			"websocket URL must not contain a fragment",
		)
	}

	if parsed.Scheme == "ws" && o.TLSConfig != nil {
		return fmt.Errorf(
			"TLS configuration requires wss scheme",
		)
	}

	if err := validateUpstreamTLS(o.TLSConfig); err != nil {
		return fmt.Errorf("TLS: %w", err)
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

	if err := validateHeaders(o.Headers); err != nil {
		return fmt.Errorf(
			"headers: %w",
			err,
		)
	}

	if err := validateForwardHeaders(o.ForwardHeaders); err != nil {
		return fmt.Errorf("forward headers: %w", err)
	}

	return nil
}

func (o DownstreamOptions) Validate() error {
	_, port, err := net.SplitHostPort(
		o.ListenAddress,
	)
	if err != nil {
		return fmt.Errorf(
			"listen address must use host:port format",
		)
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil ||
		portNumber < 0 ||
		portNumber > 65535 {
		return fmt.Errorf("invalid listen port")
	}

	if !strings.HasPrefix(o.Path, "/") ||
		strings.ContainsAny(o.Path, "?# \t\r\n{}%") {
		return fmt.Errorf(
			"invalid websocket endpoint path",
		)
	}

	if o.AcceptTimeout <= 0 {
		return fmt.Errorf(
			"accept timeout must be positive",
		)
	}

	if o.ReadHeaderTimeout <= 0 {
		return fmt.Errorf(
			"read header timeout must be positive",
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

	if err := validateDownstreamTLS(o.TLSConfig); err != nil {
		return fmt.Errorf("TLS: %w", err)
	}

	if err := transport.ValidateOriginPatterns(
		o.OriginPatterns,
	); err != nil {
		return fmt.Errorf("origin patterns: %w", err)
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

func validateForwardHeaders(names []string) error {
	seen := make(map[string]struct{}, len(names))

	for _, name := range names {
		if name == "*" {
			return fmt.Errorf("wildcard is not allowed in forwarded HTTP headers")
		}

		if !isValidHeaderName(name) {
			return fmt.Errorf(
				"invalid forwarded HTTP header name",
			)
		}

		if isReservedHeader(name) {
			return fmt.Errorf(
				"reserved forwarded HTTP header: %s",
				name,
			)
		}

		canonical := http.CanonicalHeaderKey(name)

		if _, exists := seen[canonical]; exists {
			return fmt.Errorf(
				"duplicate forwarded HTTP header: %s",
				canonical,
			)
		}

		seen[canonical] = struct{}{}
	}

	return nil
}
