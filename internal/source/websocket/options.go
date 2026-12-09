package websocket

import (
	"crypto/tls"
	"fmt"
	"net/http"
	"net/url"
)

type Options struct {
	URL            string
	MaxMessageSize int64
	Headers        http.Header
	TLSConfig      *tls.Config
}

func (o Options) Validate() error {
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

	return nil
}
