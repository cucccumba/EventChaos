package websocket

import (
	"time"

	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
)

const (
	DefaultSinkListenAddress = "127.0.0.1:8080"
	DefaultSinkPath          = "/events"

	DefaultSinkAcceptTimeout     = 30 * time.Second
	DefaultSinkWriteTimeout      = 10 * time.Second
	DefaultSinkReadHeaderTimeout = 5 * time.Second

	DefaultSinkMaxIncomingMessageSize int64 = 16 * 1024
)

type SinkConfig struct {
	ListenAddress string
	Path          string

	AcceptTimeout          time.Duration
	WriteTimeout           time.Duration
	ReadHeaderTimeout      time.Duration
	MaxIncomingMessageSize int64

	DefaultMessageType string

	OriginPatterns []string
	TLS            *tlsconfig.ServerConfig
}
