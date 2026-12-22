package websocket

import (
	"errors"
	"fmt"
	"time"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
)

const (
	DefaultMaxPendingEvents       = 1000
	DefaultMaxPendingBytes  int64 = 16 * 1024 * 1024

	DefaultResponseTimeout = 5 * time.Second
)

type InitializationConfig struct {
	Steps            []InitializationStepConfig
	MaxPendingEvents int
	MaxPendingBytes  int64
}

type InitializationStepConfig struct {
	Message         MessageConfig
	Response        *ResponseMatcherConfig
	ResponseTimeout time.Duration
}

func validateInitializationStep(
	parameters map[string]any,
) (InitializationStepConfig, error) {
	var cfg InitializationStepConfig

	if err := params.ValidateParams(
		parameters,
		"message",
		"response",
		"response_timeout",
	); err != nil {
		return cfg, err
	}

	messageParams, err := params.MapParam(
		parameters,
		"message",
	)
	if err != nil {
		return cfg, err
	}

	if messageParams == nil {
		return cfg, errors.New(
			"message is required",
		)
	}

	cfg.Message, err = validateMessage(messageParams)
	if err != nil {
		return cfg, fmt.Errorf("message: %w", err)
	}

	_, hasResponse := parameters["response"]
	_, hasTimeout := parameters["response_timeout"]

	if !hasResponse {
		if hasTimeout {
			return cfg, errors.New(
				"response_timeout requires response",
			)
		}

		return cfg, nil
	}

	responseParams, err := params.MapParam(
		parameters,
		"response",
	)
	if err != nil {
		return cfg, err
	}

	cfg.Response, err = validateResponseMatcher(
		responseParams,
	)
	if err != nil {
		return cfg, fmt.Errorf(
			"response: %w", err,
		)
	}

	cfg.ResponseTimeout, err = params.DurationParam(
		parameters,
		"response_timeout",
		DefaultResponseTimeout,
	)
	if err != nil {
		return cfg, err
	}

	if cfg.ResponseTimeout <= 0 {
		return cfg, errors.New(
			"response_timeout must be positive",
		)
	}

	return cfg, nil
}

func validateInitialization(
	parameters map[string]any,
) (InitializationConfig, error) {
	var cfg InitializationConfig

	if err := params.ValidateParams(
		parameters,
		"steps",
		"max_pending_events",
		"max_pending_bytes",
	); err != nil {
		return cfg, err
	}

	var err error

	cfg.MaxPendingEvents, err = params.IntParam(
		parameters,
		"max_pending_events",
		DefaultMaxPendingEvents,
	)
	if err != nil {
		return cfg, err
	}

	cfg.MaxPendingBytes, err = params.Int64Param(
		parameters,
		"max_pending_bytes",
		DefaultMaxPendingBytes,
	)
	if err != nil {
		return cfg, err
	}

	if cfg.MaxPendingEvents <= 0 {
		return cfg, errors.New(
			"max_pending_events must be positive",
		)
	}

	if cfg.MaxPendingBytes <= 0 {
		return cfg, errors.New(
			"max_pending_bytes must be positive",
		)
	}

	steps, err := params.ListParam(
		parameters,
		"steps",
	)
	if err != nil {
		return cfg, err
	}

	for i, item := range steps {
		raw, ok := item.(map[string]any)
		if !ok {
			return cfg, fmt.Errorf(
				"steps[%d] must be a mapping",
				i,
			)
		}

		step, err := validateInitializationStep(raw)
		if err != nil {
			return cfg, fmt.Errorf(
				"steps[%d]: %w",
				i, err,
			)
		}

		cfg.Steps = append(cfg.Steps, step)
	}

	return cfg, nil
}
