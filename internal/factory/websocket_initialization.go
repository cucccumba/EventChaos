package factory

import (
	"bytes"
	"fmt"
	"regexp"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/matcher"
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

func buildResponseMatchers(
	cfg config.MatcherConfig,
) (
	success transport.ResponseMatcher,
	reject transport.ResponseMatcher,
	err error,
) {
	switch c := cfg.(type) {
	case nil:
		return nil, nil, nil

	case config.ExactMatcherConfig:
		return transport.PayloadMatcherAdapter{
			Matcher: matcher.ExactMatcher{
				Expected: bytes.Clone(c.Expected),
			},
		}, nil, nil

	case config.ContainsMatcherConfig:
		return transport.PayloadMatcherAdapter{
			Matcher: matcher.ContainsMatcher{
				Expected: bytes.Clone(c.Expected),
			},
		}, nil, nil

	case config.RegexMatcherConfig:
		pattern, err := regexp.Compile(c.Pattern)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"invalid regex pattern",
			)
		}

		return transport.PayloadMatcherAdapter{
			Matcher: matcher.RegexMatcher{
				Pattern: pattern,
			},
			TextOnly: true,
		}, nil, nil

	case config.JSONMatcherConfig:
		success, err = buildJSONMatcher(c.MatchConditions)
		if err != nil || len(c.RejectConditions) == 0 {
			return success, nil, err
		}
		reject, err = buildJSONMatcher(c.RejectConditions)
		return success, reject, err

	default:
		return nil, nil, fmt.Errorf(
			"unsupported matcher config: %T",
			cfg,
		)
	}
}

func buildJSONMatcher(conditions []config.JSONConditionConfig) (transport.ResponseMatcher, error) {
	m, err := matcher.NewJSONMatcher(conditions)
	if err != nil {
		return nil, err
	}
	return transport.PayloadMatcherAdapter{Matcher: m, TextOnly: true}, nil
}
