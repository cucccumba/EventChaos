package websocket

import (
	"net/http"
	"slices"
	"time"

	runtimeproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type ProxyConfig struct {
	Upstream   ProxyUpstreamConfig
	Downstream ProxyDownstreamConfig

	DrainTimeout time.Duration
}

type ProxyUpstreamConfig struct {
	URL string

	Headers        map[string]string
	ForwardHeaders []string

	ConnectTimeout time.Duration
	WriteTimeout   time.Duration
	MaxMessageSize int64

	ReadBuffer transport.ReadBufferLimits

	TLS *tlsconfig.Config
}

type ProxyDownstreamConfig struct {
	transport.ServerOptions
	HandshakeWriteTimeout time.Duration

	MaxMessageSize int64
	MaxHeaderBytes int

	ReadBuffer transport.ReadBufferLimits

	Subprotocols       []string
	RequireSubprotocol bool

	TLS *tlsconfig.ServerConfig
}

func (c ProxyConfig) RuntimeOptions() runtimeproxy.Options {
	headers := make(http.Header, len(c.Upstream.Headers))

	for name, value := range c.Upstream.Headers {
		headers.Set(name, value)
	}

	server := c.Downstream.ServerOptions
	server.OriginPatterns = slices.Clone(server.OriginPatterns)

	return runtimeproxy.Options{
		DrainTimeout: c.DrainTimeout,

		Upstream: runtimeproxy.UpstreamOptions{
			URL:     c.Upstream.URL,
			Headers: headers,

			ForwardHeaders: slices.Clone(
				c.Upstream.ForwardHeaders,
			),

			ConnectTimeout: c.Upstream.ConnectTimeout,
			WriteTimeout:   c.Upstream.WriteTimeout,
			MaxMessageSize: c.Upstream.MaxMessageSize,
			ReadBuffer:     c.Upstream.ReadBuffer,
		},

		Downstream: runtimeproxy.DownstreamOptions{
			ServerOptions:         server,
			HandshakeWriteTimeout: c.Downstream.HandshakeWriteTimeout,

			MaxMessageSize: c.Downstream.MaxMessageSize,
			MaxHeaderBytes: c.Downstream.MaxHeaderBytes,
			ReadBuffer:     c.Downstream.ReadBuffer,

			Subprotocols: slices.Clone(
				c.Downstream.Subprotocols,
			),

			RequireSubprotocol: c.Downstream.RequireSubprotocol,
		},
	}
}
