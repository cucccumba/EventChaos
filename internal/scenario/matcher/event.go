package matcher

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
)

type EventMatcherConfig interface {
	eventMatcherConfig()
}

type EventPayloadMatcherConfig struct {
	Matcher PayloadMatcherConfig
}

func (EventPayloadMatcherConfig) eventMatcherConfig() {}

type KeyMatcherConfig struct {
	Matcher PayloadMatcherConfig
}

func (KeyMatcherConfig) eventMatcherConfig() {}

type IDMatcherConfig struct {
	Matcher PayloadMatcherConfig
}

func (IDMatcherConfig) eventMatcherConfig() {}

type HeaderMatcherConfig struct {
	Name    string
	Matcher PayloadMatcherConfig
}

func (HeaderMatcherConfig) eventMatcherConfig() {}

type AndMatcherConfig struct {
	Matchers []EventMatcherConfig
}

func (AndMatcherConfig) eventMatcherConfig() {}

type OrMatcherConfig struct {
	Matchers []EventMatcherConfig
}

func (OrMatcherConfig) eventMatcherConfig() {}

type NotMatcherConfig struct {
	Matcher EventMatcherConfig
}

func (NotMatcherConfig) eventMatcherConfig() {}

func ValidateEventMatcher(
	parameters map[string]any,
) (EventMatcherConfig, error) {
	return validateEventMatcher(parameters, 1)
}

// MaxMatcherDepth counts the root matcher as level one.
const MaxMatcherDepth = 32

func validateEventMatcher(
	parameters map[string]any,
	depth int,
) (EventMatcherConfig, error) {
	if depth > MaxMatcherDepth {
		return nil, fmt.Errorf(
			"maximum matcher depth exceeded",
		)
	}

	matcherType, err := params.StringParam(
		parameters,
		"type",
		"",
	)
	if err != nil {
		return nil, err
	}

	switch matcherType {
	case "payload", "key", "id", "header":
		return validateFieldMatcher(
			matcherType,
			parameters,
		)

	case "and", "or":
		return validateLogicalMatchers(
			matcherType,
			parameters,
			depth,
		)

	case "not":
		return validateNotMatcher(
			parameters,
			depth,
		)

	default:
		return nil, fmt.Errorf(
			"unsupported event matcher type: %q",
			matcherType,
		)
	}
}

func validateFieldMatcher(
	matcherType string,
	parameters map[string]any,
) (EventMatcherConfig, error) {
	allowed := []string{"type", "matcher"}

	if matcherType == "header" {
		allowed = append(allowed, "name")
	}

	if err := params.ValidateParams(
		parameters,
		allowed...,
	); err != nil {
		return nil, err
	}

	rawMatcher, err := params.MapParam(
		parameters,
		"matcher",
	)
	if err != nil {
		return nil, err
	}

	if rawMatcher == nil {
		return nil, fmt.Errorf("matcher is required")
	}

	payloadMatcher, err := ValidatePayloadMatcher(
		rawMatcher,
	)
	if err != nil {
		return nil, fmt.Errorf("matcher: %w", err)
	}

	switch matcherType {
	case "payload":
		return EventPayloadMatcherConfig{
			Matcher: payloadMatcher,
		}, nil

	case "key":
		return KeyMatcherConfig{
			Matcher: payloadMatcher,
		}, nil

	case "id":
		return IDMatcherConfig{
			Matcher: payloadMatcher,
		}, nil

	case "header":
		name, err := params.StringParam(
			parameters,
			"name",
			"",
		)
		if err != nil {
			return nil, err
		}

		if name == "" {
			return nil, fmt.Errorf(
				"header name must not be empty",
			)
		}

		return HeaderMatcherConfig{
			Name:    name,
			Matcher: payloadMatcher,
		}, nil

	default:
		return nil, fmt.Errorf(
			"unsupported field matcher type: %q",
			matcherType,
		)
	}
}

func validateLogicalMatchers(
	matcherType string,
	parameters map[string]any,
	depth int,
) (EventMatcherConfig, error) {
	if err := params.ValidateParams(
		parameters,
		"type",
		"matchers",
	); err != nil {
		return nil, err
	}

	items, err := params.ListParam(
		parameters,
		"matchers",
	)
	if err != nil {
		return nil, err
	}

	if len(items) == 0 {
		return nil, fmt.Errorf(
			"matchers must not be empty",
		)
	}

	matchers := make(
		[]EventMatcherConfig,
		0,
		len(items),
	)

	for i, item := range items {
		raw, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf(
				"matchers[%d] must be a mapping", i,
			)
		}

		child, err := validateEventMatcher(
			raw,
			depth+1,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"matchers[%d]: %w", i, err,
			)
		}

		matchers = append(matchers, child)
	}

	switch matcherType {
	case "and":
		return AndMatcherConfig{
			Matchers: matchers,
		}, nil

	case "or":
		return OrMatcherConfig{
			Matchers: matchers,
		}, nil

	default:
		return nil, fmt.Errorf(
			"unsupported logical matcher type: %q",
			matcherType,
		)
	}
}

func validateNotMatcher(
	parameters map[string]any,
	depth int,
) (EventMatcherConfig, error) {
	if err := params.ValidateParams(
		parameters,
		"type",
		"matcher",
	); err != nil {
		return nil, err
	}

	raw, err := params.MapParam(
		parameters,
		"matcher",
	)
	if err != nil {
		return nil, err
	}

	if raw == nil {
		return nil, fmt.Errorf("matcher is required")
	}

	child, err := validateEventMatcher(
		raw,
		depth+1,
	)
	if err != nil {
		return nil, fmt.Errorf("matcher: %w", err)
	}

	return NotMatcherConfig{
		Matcher: child,
	}, nil
}
