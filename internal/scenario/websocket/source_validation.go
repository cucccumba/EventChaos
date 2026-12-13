package websocket

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

var headerNamePattern = regexp.MustCompile(
	"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$",
)

func ValidateSource(
	parameters map[string]any,
) (SourceConfig, error) {
	if err := params.ValidateParams(
		parameters,
		"url",
		"max_message_size",
		"read_buffer",
		"headers",
		"connect_timeout",
		"initialization_timeout",
		"reconnect",
		"tls",
		"initialization",
	); err != nil {
		return SourceConfig{}, err
	}

	rawURL, err := params.StringParam(parameters, "url", "")
	if err != nil {
		return SourceConfig{}, err
	}

	if err := validateWebSocketURL(rawURL); err != nil {
		return SourceConfig{}, err
	}

	maxMessageSize, err := params.Int64Param(
		parameters,
		"max_message_size",
		DefaultWebSocketMaxMessageSize,
	)
	if err != nil {
		return SourceConfig{}, err
	}

	if maxMessageSize <= 0 {
		return SourceConfig{}, errors.New(
			"max_message_size must be positive",
		)
	}

	headers, err := params.StringMapParam(
		parameters,
		"headers",
	)
	if err != nil {
		return SourceConfig{}, err
	}

	bufferParams, err := params.MapParam(parameters, "read_buffer")
	if err != nil {
		return SourceConfig{}, err
	}
	buffer, err := validateReadBuffer(bufferParams)
	if err != nil {
		return SourceConfig{}, fmt.Errorf("read_buffer: %w", err)
	}

	if err := validateWebSocketHeaders(headers); err != nil {
		return SourceConfig{}, err
	}

	connectTimeout, err := params.DurationParam(
		parameters,
		"connect_timeout",
		DefaultWebSocketConnectTimeout,
	)
	if err != nil {
		return SourceConfig{}, err
	}

	if connectTimeout < 0 {
		return SourceConfig{}, errors.New(
			"connect_timeout must not be negative",
		)
	}

	initializationTimeout, err := params.DurationParam(
		parameters,
		"initialization_timeout",
		DefaultWebSocketInitializationTimeout,
	)
	if err != nil {
		return SourceConfig{}, err
	}

	if initializationTimeout < 0 {
		return SourceConfig{}, errors.New(
			"initialization_timeout must not be negative",
		)
	}

	reconnectParams, err := params.MapParam(
		parameters,
		"reconnect",
	)
	if err != nil {
		return SourceConfig{}, err
	}

	reconnect, err := validateWebSocketReconnect(
		reconnectParams,
	)
	if err != nil {
		return SourceConfig{}, fmt.Errorf(
			"reconnect: %w", err,
		)
	}

	var tlsConfig *tlsconfig.Config

	if _, exists := parameters["tls"]; exists {
		tlsParams, err := params.MapParam(
			parameters,
			"tls",
		)
		if err != nil {
			return SourceConfig{}, err
		}

		parsedURL, err := url.Parse(rawURL)
		if err != nil {
			return SourceConfig{}, errors.New(
				"invalid websocket URL",
			)
		}

		if parsedURL.Scheme != "wss" {
			return SourceConfig{}, errors.New(
				"TLS configuration requires wss scheme",
			)
		}

		cfg, err := tlsconfig.Validate(tlsParams)
		if err != nil {
			return SourceConfig{}, fmt.Errorf(
				"tls: %w", err,
			)
		}

		tlsConfig = &cfg
	}

	var initialization InitializationConfig

	if _, exists := parameters["initialization"]; exists {
		initParams, err := params.MapParam(
			parameters,
			"initialization",
		)
		if err != nil {
			return SourceConfig{}, err
		}

		initialization, err = validateInitialization(
			initParams,
		)
		if err != nil {
			return SourceConfig{}, fmt.Errorf(
				"initialization: %w",
				err,
			)
		}
	}

	return SourceConfig{
		URL:                   rawURL,
		MaxMessageSize:        maxMessageSize,
		ReadBuffer:            buffer,
		Headers:               headers,
		ConnectTimeout:        connectTimeout,
		InitializationTimeout: initializationTimeout,
		Reconnect:             reconnect,
		TLS:                   tlsConfig,
		Initialization:        initialization,
	}, nil
}

func validateReadBuffer(parameters map[string]any) (transport.ReadBufferLimits, error) {
	var limits transport.ReadBufferLimits
	if err := params.ValidateParams(parameters, "max_events", "max_bytes"); err != nil {
		return limits, err
	}
	var err error
	limits.MaxEvents, err = params.IntParam(parameters, "max_events", transport.DefaultReadBufferEvents)
	if err != nil {
		return limits, err
	}
	limits.MaxBytes, err = params.Int64Param(parameters, "max_bytes", transport.DefaultReadBufferBytes)
	if err != nil {
		return limits, err
	}
	return limits, limits.Validate()
}

func validateWebSocketURL(rawURL string) error {
	if strings.TrimSpace(rawURL) == "" {
		return errors.New("websocket URL is required")
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		return errors.New("invalid websocket URL")
	}

	if parsed.Scheme != "ws" &&
		parsed.Scheme != "wss" {
		return errors.New(
			"websocket URL must use ws or wss scheme",
		)
	}

	if parsed.Hostname() == "" {
		return errors.New(
			"websocket URL must contain a host",
		)
	}

	return nil
}

func validateWebSocketHeaders(
	headers map[string]string,
) error {
	names := make(map[string]struct{}, len(headers))

	for name, value := range headers {
		if !headerNamePattern.MatchString(name) {
			return errors.New(
				"invalid HTTP header name",
			)
		}

		normalized := strings.ToLower(name)

		if _, exists := names[normalized]; exists {
			return errors.New(
				"duplicate HTTP header name",
			)
		}

		names[normalized] = struct{}{}

		for i := 0; i < len(value); i++ {
			b := value[i]

			if (b < 32 && b != '\t') || b == 127 {
				return errors.New(
					"invalid HTTP header value",
				)
			}
		}
	}

	return nil
}

func validateWebSocketReconnect(
	parameters map[string]any,
) (ReconnectConfig, error) {
	var cfg ReconnectConfig

	if err := params.ValidateParams(
		parameters,
		"enabled",
		"initial_delay",
		"max_delay",
		"max_attempts",
		"jitter",
	); err != nil {
		return cfg, err
	}

	var err error

	cfg.Enabled, err = params.BoolParam(
		parameters, "enabled", false,
	)
	if err != nil {
		return cfg, err
	}

	cfg.InitialDelay, err = params.DurationParam(
		parameters,
		"initial_delay",
		DefaultReconnectInitialDelay,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxDelay, err = params.DurationParam(
		parameters,
		"max_delay",
		DefaultReconnectMaxDelay,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxAttempts, err = params.IntParam(
		parameters,
		"max_attempts",
		DefaultReconnectMaxAttempts,
	)
	if err != nil {
		return cfg, err
	}

	cfg.Jitter, err = params.FloatParam(
		parameters,
		"jitter",
		DefaultReconnectJitter,
	)
	if err != nil {
		return cfg, err
	}

	if cfg.InitialDelay <= 0 {
		return cfg, errors.New(
			"initial_delay must be positive",
		)
	}

	if cfg.MaxDelay < cfg.InitialDelay {
		return cfg, errors.New(
			"max_delay must be >= initial_delay",
		)
	}

	if cfg.MaxAttempts < 0 {
		return cfg, errors.New(
			"max_attempts must not be negative",
		)
	}

	if !(cfg.Jitter >= 0 && cfg.Jitter <= 1) {
		return cfg, errors.New(
			"jitter must be between 0 and 1",
		)
	}

	return cfg, nil
}
