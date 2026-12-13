package websocket

import (
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	ws "github.com/coder/websocket"
	tlstransport "github.com/cucccumba/eventchaos/internal/transport/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Options struct {
	ListenAddress string
	Path          string

	AcceptTimeout          time.Duration
	WriteTimeout           time.Duration
	ReadHeaderTimeout      time.Duration
	MaxIncomingMessageSize int64

	DefaultMessageType ws.MessageType

	TLSConfig      *tls.Config
	OriginPatterns []string
}

func (o Options) Validate() error {
	_, port, err := net.SplitHostPort(o.ListenAddress)
	if err != nil {
		return fmt.Errorf(
			"listen address must use host:port format",
		)
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 0 || portNumber > 65535 {
		return fmt.Errorf("invalid listen port")
	}

	if !strings.HasPrefix(o.Path, "/") ||
		strings.ContainsAny(o.Path, "?# \t\r\n{}%") {
		return fmt.Errorf("invalid websocket endpoint path")
	}

	if o.AcceptTimeout < 0 {
		return fmt.Errorf(
			"accept timeout must not be negative",
		)
	}

	if o.WriteTimeout < 0 {
		return fmt.Errorf(
			"write timeout must not be negative",
		)
	}

	if o.ReadHeaderTimeout <= 0 {
		return fmt.Errorf(
			"read header timeout must be positive",
		)
	}

	if o.MaxIncomingMessageSize <= 0 {
		return fmt.Errorf(
			"maximum incoming message size must be positive",
		)
	}

	switch o.DefaultMessageType {
	case ws.MessageText, ws.MessageBinary:
	default:
		return fmt.Errorf(
			"unsupported default websocket message type: %d",
			o.DefaultMessageType,
		)
	}

	if err := tlstransport.ValidateServerConfig(
		o.TLSConfig,
	); err != nil {
		return fmt.Errorf("server TLS: %w", err)
	}

	if err := transport.ValidateOriginPatterns(
		o.OriginPatterns,
	); err != nil {
		return err
	}

	return nil
}

func DefaultOptions() Options {
	return Options{
		ListenAddress: "127.0.0.1:8080",
		Path:          "/events",

		AcceptTimeout:          30 * time.Second,
		WriteTimeout:           10 * time.Second,
		ReadHeaderTimeout:      5 * time.Second,
		MaxIncomingMessageSize: 16 * 1024,

		DefaultMessageType: ws.MessageText,
	}
}
