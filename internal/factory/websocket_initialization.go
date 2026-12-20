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

		matcher, err := buildResponseMatcher(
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
				Matcher:         matcher,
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

func buildResponseMatcher(
	cfg config.MatcherConfig,
) (transport.ResponseMatcher, error) {
	switch c := cfg.(type) {
	case nil:
		return nil, nil

	case config.ExactMatcherConfig:
		return transport.PayloadMatcherAdapter{
			Matcher: matcher.ExactMatcher{
				Expected: bytes.Clone(c.Expected),
			},
		}, nil

	case config.ContainsMatcherConfig:
		return transport.PayloadMatcherAdapter{
			Matcher: matcher.ContainsMatcher{
				Expected: bytes.Clone(c.Expected),
			},
		}, nil

	case config.RegexMatcherConfig:
		pattern, err := regexp.Compile(c.Pattern)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid regex pattern",
			)
		}

		return transport.PayloadMatcherAdapter{
			Matcher: matcher.RegexMatcher{
				Pattern: pattern,
			},
			TextOnly: true,
		}, nil

	case config.JSONMatcherConfig:
		return transport.JSONMatcher{
			MatchConditions: buildJSONConditions(
				c.MatchConditions,
			),
			RejectConditions: buildJSONConditions(
				c.RejectConditions,
			),
		}, nil

	default:
		return nil, fmt.Errorf(
			"unsupported matcher config: %T",
			cfg,
		)
	}
}

func buildJSONConditions(
	configs []config.JSONConditionConfig,
) []transport.JSONCondition {
	result := make(
		[]transport.JSONCondition,
		0,
		len(configs),
	)

	for _, cfg := range configs {
		result = append(
			result,
			transport.JSONCondition{
				Path:     cfg.Path,
				Expected: bytes.Clone(cfg.Expected),
			},
		)
	}

	return result
}
