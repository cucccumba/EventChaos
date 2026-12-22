package websocket

import (
	"crypto/tls"
	"fmt"

	tlstransport "github.com/cucccumba/eventchaos/internal/transport/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Options struct {
	transport.SinkOptions
	TLSConfig *tls.Config
}

func (o Options) Validate() error {
	if err := o.SinkOptions.Validate(); err != nil {
		return err
	}
	if err := tlstransport.ValidateServerConfig(
		o.TLSConfig,
	); err != nil {
		return fmt.Errorf("server TLS: %w", err)
	}

	return nil
}

func DefaultOptions() Options { return Options{SinkOptions: transport.DefaultSinkOptions()} }
