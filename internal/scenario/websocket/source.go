package websocket

import (
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type SourceConfig struct {
	transport.SourceOptions
	Headers        map[string]string
	TLS            *tlsconfig.Config
	Initialization InitializationConfig
}
