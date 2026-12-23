package factory

import (
	"bytes"
	"fmt"

	ws "github.com/coder/websocket"

	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
	config "github.com/cucccumba/eventchaos/internal/scenario/websocket"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func buildWebSocketInitialization(
	cfg config.InitializationConfig,
) (transport.InitializationOptions, error) {
	options := transport.InitializationOptions{
		MaxPendingEvents: cfg.MaxPendingEvents,
		MaxPendingBytes:  cfg.MaxPendingBytes,

		Steps: make(
			[]transport.InitializationStep,
			0,
			len(cfg.Steps),
		),
	}

	for i, step := range cfg.Steps {
		message, err := buildInitialMessage(
			step.Message,
		)
		if err != nil {
			return options, fmt.Errorf(
				"initialization step %d: %w",
				i, err,
			)
		}

		successMatcher, rejectMatcher, err := buildResponseMatchers(
			step.Response,
		)
		if err != nil {
			return options, fmt.Errorf(
				"initialization step %d: %w",
				i, err,
			)
		}

		options.Steps = append(
			options.Steps,
			transport.InitializationStep{
				Message:         message,
				SuccessMatcher:  successMatcher,
				RejectMatcher:   rejectMatcher,
				ResponseTimeout: step.ResponseTimeout,
			},
		)
	}

	return options, options.Validate()
}

func buildResponseMatchers(
	cfg *config.ResponseMatcherConfig,
) (
	success transport.ResponseMatcher,
	reject transport.ResponseMatcher,
	err error,
) {
	if cfg == nil {
		return nil, nil, nil
	}

	if cfg.SuccessMatcher == nil {
		return nil, nil, fmt.Errorf(
			"success matcher is required",
		)
	}

	success, err = buildResponseMatcher(
		cfg.SuccessMatcher,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"success matcher: %w", err,
		)
	}

	reject, err = buildResponseMatcher(
		cfg.RejectMatcher,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"reject matcher: %w", err,
		)
	}

	return success, reject, nil
}

func buildResponseMatcher(
	cfg matchconfig.PayloadMatcherConfig,
) (transport.ResponseMatcher, error) {
	if cfg == nil {
		return nil, nil
	}

	m, err := BuildPayloadMatcher(cfg)
	if err != nil {
		return nil, err
	}

	textOnly := false

	switch cfg.(type) {
	case matchconfig.RegexMatcherConfig,
		matchconfig.JSONMatcherConfig:
		textOnly = true
	}

	return transport.PayloadMatcherAdapter{
		Matcher:  m,
		TextOnly: textOnly,
	}, nil
}

func buildInitialMessage(
	cfg config.MessageConfig,
) (transport.InitialMessage, error) {
	var messageType ws.MessageType

	switch cfg.Type {
	case config.MessageText:
		messageType = ws.MessageText

	case config.MessageBinary:
		messageType = ws.MessageBinary

	default:
		return transport.InitialMessage{}, fmt.Errorf(
			"unsupported initial message type",
		)
	}

	message := transport.InitialMessage{
		Type:    messageType,
		Payload: bytes.Clone(cfg.Payload),
	}

	return message, message.Validate()
}
