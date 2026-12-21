package websocket

import (
	"time"

	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type ProxyConfig struct {
	Upstream   ProxyUpstreamConfig
	Downstream ProxyDownstreamConfig

	DrainTimeout time.Duration
}

type ProxyUpstreamConfig struct {
	transport.ProxyUpstreamOptions
	Headers map[string]string
	TLS     *tlsconfig.Config
}

type ProxyDownstreamConfig struct {
	transport.ProxyDownstreamOptions
	TLS *tlsconfig.ServerConfig
}
