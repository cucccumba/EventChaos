package websocket

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	ws "github.com/coder/websocket"
)

type SinkOptions struct {
	ListenAddress string
	Path          string

	AcceptTimeout          time.Duration
	WriteTimeout           time.Duration
	ReadHeaderTimeout      time.Duration
	MaxIncomingMessageSize int64

	DefaultMessageType ws.MessageType

	OriginPatterns []string
}

func DefaultSinkOptions() SinkOptions {
	return SinkOptions{
		ListenAddress:          "127.0.0.1:8080",
		Path:                   "/events",
		AcceptTimeout:          30 * time.Second,
		WriteTimeout:           10 * time.Second,
		ReadHeaderTimeout:      5 * time.Second,
		MaxIncomingMessageSize: 16 << 10,
		DefaultMessageType:     ws.MessageText,
	}
}

func (c SinkOptions) Validate() error {
	_, port, err := net.SplitHostPort(
		c.ListenAddress,
	)
	if err != nil {
		return errors.New(
			"listen_address must use host:port format",
		)
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil ||
		portNumber < 0 ||
		portNumber > 65535 {
		return errors.New("invalid listen port")
	}

	if !strings.HasPrefix(c.Path, "/") ||
		strings.ContainsAny(c.Path, "?# \t\r\n{}%") {
		return errors.New("invalid websocket path")
	}

	if c.AcceptTimeout < 0 {
		return errors.New(
			"accept_timeout must not be negative",
		)
	}

	if c.WriteTimeout < 0 {
		return errors.New(
			"write_timeout must not be negative",
		)
	}

	if c.ReadHeaderTimeout <= 0 {
		return errors.New(
			"read_header_timeout must be positive",
		)
	}

	if c.MaxIncomingMessageSize <= 0 {
		return errors.New(
			"max_incoming_message_size must be positive",
		)
	}

	switch c.DefaultMessageType {
	case ws.MessageText, ws.MessageBinary:
	default:
		return errors.New(
			"default_message_type must be text or binary",
		)
	}

	if err := ValidateOriginPatterns(
		c.OriginPatterns,
	); err != nil {
		return fmt.Errorf("origin_patterns: %w", err)
	}

	return nil
}
