package websocket

import (
	"errors"
	"fmt"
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

	cfg := SourceConfig{SourceOptions: transport.DefaultSourceOptions()}
	var err error
	cfg.URL, err = params.StringParam(parameters, "url", "")
	if err != nil {
		return SourceConfig{}, err
	}
	cfg.MaxMessageSize, err = params.Int64Param(parameters, "max_message_size", cfg.MaxMessageSize)
	if err != nil {
		return SourceConfig{}, err
	}
	cfg.Headers, err = params.StringMapParam(parameters, "headers")
	if err != nil {
		return SourceConfig{}, err
	}
	if err := validateWebSocketHeaders(cfg.Headers); err != nil {
		return SourceConfig{}, err
	}
	buffer, err := params.MapParam(parameters, "read_buffer")
	if err != nil {
		return SourceConfig{}, err
	}
	cfg.ReadBuffer, err = parseReadBuffer(buffer, cfg.ReadBuffer)
	if err != nil {
		return SourceConfig{}, fmt.Errorf("read_buffer: %w", err)
	}
	cfg.ConnectTimeout, err = params.DurationParam(parameters, "connect_timeout", cfg.ConnectTimeout)
	if err != nil {
		return SourceConfig{}, err
	}
	cfg.InitializationTimeout, err = params.DurationParam(parameters, "initialization_timeout", cfg.InitializationTimeout)
	if err != nil {
		return SourceConfig{}, err
	}
	reconnect, err := params.MapParam(parameters, "reconnect")
	if err != nil {
		return SourceConfig{}, err
	}
	cfg.Reconnect, err = parseReconnect(reconnect, cfg.Reconnect)
	if err != nil {
		return SourceConfig{}, fmt.Errorf("reconnect: %w", err)
	}
	_, hasTLS := parameters["tls"]
	if err := cfg.SourceOptions.Validate(hasTLS); err != nil {
		return SourceConfig{}, err
	}

	if hasTLS {
		tlsParams, err := params.MapParam(
			parameters,
			"tls",
		)
		if err != nil {
			return SourceConfig{}, err
		}

		tls, err := tlsconfig.Validate(tlsParams)
		if err != nil {
			return SourceConfig{}, fmt.Errorf(
				"tls: %w", err,
			)
		}

		cfg.TLS = &tls
	}

	if _, exists := parameters["initialization"]; exists {
		initParams, err := params.MapParam(
			parameters,
			"initialization",
		)
		if err != nil {
			return SourceConfig{}, err
		}

		cfg.Initialization, err = validateInitialization(
			initParams,
		)
		if err != nil {
			return SourceConfig{}, fmt.Errorf(
				"initialization: %w",
				err,
			)
		}
	}

	return cfg, nil
}

func parseReadBuffer(parameters map[string]any, limits transport.ReadBufferLimits) (transport.ReadBufferLimits, error) {
	if err := params.ValidateParams(parameters, "max_events", "max_bytes"); err != nil {
		return limits, err
	}
	var err error
	limits.MaxEvents, err = params.IntParam(parameters, "max_events", limits.MaxEvents)
	if err != nil {
		return limits, err
	}
	limits.MaxBytes, err = params.Int64Param(parameters, "max_bytes", limits.MaxBytes)
	if err != nil {
		return limits, err
	}
	return limits, nil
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

func parseReconnect(parameters map[string]any, cfg transport.ReconnectOptions) (transport.ReconnectOptions, error) {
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
		parameters, "enabled", cfg.Enabled,
	)
	if err != nil {
		return cfg, err
	}

	cfg.InitialDelay, err = params.DurationParam(
		parameters,
		"initial_delay",
		cfg.InitialDelay,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxDelay, err = params.DurationParam(
		parameters,
		"max_delay",
		cfg.MaxDelay,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxAttempts, err = params.IntParam(
		parameters,
		"max_attempts",
		cfg.MaxAttempts,
	)
	if err != nil {
		return cfg, err
	}

	cfg.Jitter, err = params.FloatParam(
		parameters,
		"jitter",
		cfg.Jitter,
	)
	if err != nil {
		return cfg, err
	}

	return cfg, nil
}

func validateReadBuffer(parameters map[string]any) (transport.ReadBufferLimits, error) {
	limits, err := parseReadBuffer(parameters, transport.ReadBufferLimits{MaxEvents: transport.DefaultReadBufferEvents, MaxBytes: transport.DefaultReadBufferBytes})
	if err != nil {
		return limits, err
	}
	return limits, limits.Validate()
}
