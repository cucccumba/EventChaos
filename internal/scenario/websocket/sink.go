package websocket

import (
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type SinkConfig struct {
	transport.SinkOptions
	TLS *tlsconfig.ServerConfig
}
