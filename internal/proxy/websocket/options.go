package websocket

import (
	"crypto/tls"
	"fmt"
	"log"
	"net/http"
	"time"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

// TODO: Consider limiting concurrent downstream
// connections for non-loopback deployments.
type Options struct {
	Upstream   UpstreamOptions
	Downstream DownstreamOptions
	// DrainTimeout bounds forwarding after a peer sends close code 1000.
	// Zero uses the default timeout.
	DrainTimeout time.Duration

	Seed int64

	DownstreamToUpstream DirectionOptions
	UpstreamToDownstream DirectionOptions

	Logger *log.Logger
}

type UpstreamOptions struct {
	transport.ProxyUpstreamOptions
	Headers   http.Header
	TLSConfig *tls.Config
}

type DownstreamOptions struct {
	transport.ProxyDownstreamOptions
	TLSConfig *tls.Config
}

func DefaultOptions() Options {
	defaults := transport.DefaultProxyOptions()
	return Options{
		DrainTimeout: defaults.DrainTimeout,
		Upstream:     UpstreamOptions{ProxyUpstreamOptions: defaults.Upstream},
		Downstream:   DownstreamOptions{ProxyDownstreamOptions: defaults.Downstream},
	}
}

func (o Options) Validate() error {
	shared := transport.ProxyOptions{
		DrainTimeout: o.DrainTimeout,
		Upstream:     o.Upstream.ProxyUpstreamOptions,
		Downstream:   o.Downstream.ProxyDownstreamOptions,
	}
	if err := shared.Validate(o.Upstream.TLSConfig != nil); err != nil {
		return err
	}
	if err := transport.ValidateProxyHeaders(o.Upstream.Headers); err != nil {
		return fmt.Errorf("upstream: headers: %w", err)
	}
	if err := validateUpstreamTLS(o.Upstream.TLSConfig); err != nil {
		return fmt.Errorf("upstream: TLS: %w", err)
	}
	if err := validateDownstreamTLS(o.Downstream.TLSConfig); err != nil {
		return fmt.Errorf("downstream: TLS: %w", err)
	}
	return nil
}
