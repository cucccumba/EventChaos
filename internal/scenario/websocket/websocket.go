package websocket

import (
	"time"

	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
)

const (
	DefaultWebSocketMaxMessageSize int64 = 16 * 1024 * 1024

	DefaultWebSocketConnectTimeout = 10 * time.Second

	DefaultWebSocketInitializationTimeout = 30 * time.Second

	DefaultReconnectInitialDelay = time.Second
	DefaultReconnectMaxDelay     = 30 * time.Second
	DefaultReconnectMaxAttempts  = 0
	DefaultReconnectJitter       = 0.0
)

type SourceConfig struct {
	URL            string
	MaxMessageSize int64
	Headers        map[string]string

	ConnectTimeout        time.Duration
	InitializationTimeout time.Duration

	Reconnect ReconnectConfig
	TLS       *tlsconfig.Config

	Initialization InitializationConfig
}

type ReconnectConfig struct {
	Enabled      bool
	InitialDelay time.Duration
	MaxDelay     time.Duration
	MaxAttempts  int
	Jitter       float64
}
