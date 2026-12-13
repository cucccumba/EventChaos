package websocket

import (
	"crypto/tls"
	"fmt"
	"net/http"
	"net/url"
	"time"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Options struct {
	ReadBuffer     transport.ReadBufferLimits
	URL            string
	MaxMessageSize int64
	Headers        http.Header
	TLSConfig      *tls.Config
	Initialization transport.InitializationOptions

	ConnectTimeout        time.Duration
	InitializationTimeout time.Duration
	Reconnect             ReconnectOptions
}

func (o Options) Validate() error {
	if o.ReadBuffer != (transport.ReadBufferLimits{}) {
		if err := o.ReadBuffer.Validate(); err != nil {
			return fmt.Errorf("read buffer: %w", err)
		}
	}
	parsed, err := url.Parse(o.URL)
	if err != nil {
		return fmt.Errorf("invalid websocket URL")
	}

	if parsed.Scheme != "ws" && parsed.Scheme != "wss" {
		return fmt.Errorf("websocket URL must use ws or wss scheme")
	}

	if parsed.Hostname() == "" {
		return fmt.Errorf("websocket URL must contain a host")
	}

	if o.MaxMessageSize <= 0 {
		return fmt.Errorf("maximum message size must be positive")
	}

	if parsed.Scheme == "ws" && o.TLSConfig != nil {
		return fmt.Errorf(
			"TLS configuration requires wss scheme",
		)
	}

	if o.ConnectTimeout < 0 {
		return fmt.Errorf(
			"connect timeout must not be negative",
		)
	}

	if o.InitializationTimeout < 0 {
		return fmt.Errorf(
			"initialization timeout must not be negative",
		)
	}

	if err := o.Reconnect.Validate(); err != nil {
		return err
	}

	return o.Initialization.Validate()
}
