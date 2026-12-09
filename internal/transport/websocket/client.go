package websocket

import (
	"crypto/tls"
	"net/http"
)

func NewHTTPClient(config *tls.Config) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()

	if config != nil {
		transport.TLSClientConfig = config.Clone()
	}

	return &http.Client{
		Transport: transport,
	}
}
