package websocket

import (
	"time"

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
}

type ProxyDownstreamConfig struct {
	ListenAddress string
	Path          string

	AcceptTimeout         time.Duration
	ReadHeaderTimeout     time.Duration
	HandshakeWriteTimeout time.Duration
	WriteTimeout          time.Duration

	MaxMessageSize int64
	MaxHeaderBytes int

	ReadBuffer transport.ReadBufferLimits

	OriginPatterns     []string
	Subprotocols       []string
	RequireSubprotocol bool
}
