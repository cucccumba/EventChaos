package websocket

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

type SourceOptions struct {
	URL                   string
	MaxMessageSize        int64
	ReadBuffer            ReadBufferLimits
	ConnectTimeout        time.Duration
	InitializationTimeout time.Duration
	Reconnect             ReconnectOptions
}

type ReconnectOptions struct {
	Enabled      bool
	InitialDelay time.Duration
	MaxDelay     time.Duration
	MaxAttempts  int
	Jitter       float64
}

func DefaultSourceOptions() SourceOptions {
	return SourceOptions{
		MaxMessageSize:        16 << 20,
		ReadBuffer:            ReadBufferLimits{MaxEvents: DefaultReadBufferEvents, MaxBytes: DefaultReadBufferBytes},
		ConnectTimeout:        10 * time.Second,
		InitializationTimeout: 30 * time.Second,
		Reconnect:             ReconnectOptions{InitialDelay: time.Second, MaxDelay: 30 * time.Second},
	}
}

func (o SourceOptions) Validate(hasTLS bool) error {
	if err := ValidateURL(o.URL, hasTLS); err != nil {
		return err
	}
	if o.MaxMessageSize <= 0 {
		return errors.New("max_message_size must be positive")
	}
	if err := o.ReadBuffer.Validate(); err != nil {
		return fmt.Errorf("read_buffer: %w", err)
	}
	if o.ConnectTimeout < 0 {
		return errors.New("connect_timeout must not be negative")
	}
	if o.InitializationTimeout < 0 {
		return errors.New("initialization_timeout must not be negative")
	}
	if err := o.Reconnect.Validate(); err != nil {
		return fmt.Errorf("reconnect: %w", err)
	}
	return nil
}

func ValidateURL(rawURL string, hasTLS bool) error {
	_, err := parseWebSocketURL(rawURL, hasTLS)
	return err
}

func parseWebSocketURL(rawURL string, hasTLS bool) (*url.URL, error) {
	if strings.TrimSpace(rawURL) == "" {
		return nil, errors.New("websocket URL is required")
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, errors.New("invalid websocket URL")
	}

	if parsed.Scheme != "ws" &&
		parsed.Scheme != "wss" {
		return nil, errors.New(
			"websocket URL must use ws or wss scheme",
		)
	}

	if parsed.Hostname() == "" {
		return nil, errors.New(
			"websocket URL must contain a host",
		)
	}

	if hasTLS && parsed.Scheme != "wss" {
		return nil, errors.New("TLS configuration requires wss scheme")
	}
	return parsed, nil
}

func (cfg ReconnectOptions) Validate() error {
	if cfg.InitialDelay <= 0 {
		return errors.New(
			"initial_delay must be positive",
		)
	}

	if cfg.MaxDelay < cfg.InitialDelay {
		return errors.New(
			"max_delay must be >= initial_delay",
		)
	}

	if cfg.MaxAttempts < 0 {
		return errors.New(
			"max_attempts must not be negative",
		)
	}

	if !(cfg.Jitter >= 0 && cfg.Jitter <= 1) {
		return errors.New(
			"jitter must be between 0 and 1",
		)
	}

	return nil
}
