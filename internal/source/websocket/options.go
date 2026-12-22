package websocket

import (
	"crypto/tls"
	"net/http"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Options struct {
	transport.SourceOptions
	Headers        http.Header
	TLSConfig      *tls.Config
	Initialization transport.InitializationOptions
}

func (o Options) Validate() error {
	// Direct callers may omit the buffer and disabled reconnect policy.
	defaults := transport.DefaultSourceOptions()
	if o.ReadBuffer == (transport.ReadBufferLimits{}) {
		o.ReadBuffer = defaults.ReadBuffer
	}
	if o.Reconnect == (transport.ReconnectOptions{}) {
		o.Reconnect = defaults.Reconnect
	}
	if err := o.SourceOptions.Validate(o.TLSConfig != nil); err != nil {
		return err
	}
	return o.Initialization.Validate()
}
