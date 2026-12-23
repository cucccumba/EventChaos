package factory

import (
	"bytes"
	"fmt"
	"regexp"

	"github.com/cucccumba/eventchaos/internal/matcher"
	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
)

func BuildPayloadMatcher(
	cfg matchconfig.PayloadMatcherConfig,
) (matcher.PayloadMatcher, error) {
	var m matcher.PayloadMatcher

	switch c := cfg.(type) {
	case matchconfig.ExactMatcherConfig:
		m = matcher.ExactMatcher{
			Expected: bytes.Clone(c.Expected),
		}

	case matchconfig.ContainsMatcherConfig:
		m = matcher.ContainsMatcher{
			Expected: bytes.Clone(c.Expected),
		}

	case matchconfig.RegexMatcherConfig:
		pattern, err := regexp.Compile(c.Pattern)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid regex pattern: %w",
				err,
			)
		}

		m = matcher.RegexMatcher{
			Pattern: pattern,
		}

	case matchconfig.JSONMatcherConfig:
		return matcher.NewJSONMatcher(c.Conditions)

	default:
		return nil, fmt.Errorf(
			"unsupported payload matcher config: %T",
			cfg,
		)
	}

	if err := m.Validate(); err != nil {
		return nil, err
	}

	return m, nil
}

func BuildEventMatcher(
	cfg matchconfig.EventMatcherConfig,
) (matcher.EventMatcher, error) {
	return buildEventMatcher(cfg, 1)
}

func buildEventMatcher(
	cfg matchconfig.EventMatcherConfig,
	depth int,
) (matcher.EventMatcher, error) {
	if depth > matchconfig.MaxMatcherDepth {
		return nil, fmt.Errorf("maximum matcher depth exceeded")
	}

	if cfg == nil {
		return nil, fmt.Errorf("no matcher config specified")
	}

	var m matcher.EventMatcher

	switch c := cfg.(type) {
	case matchconfig.HeaderMatcherConfig:
		payloadMatcher, err := BuildPayloadMatcher(
			c.Matcher,
		)
		if err != nil {
			return nil, fmt.Errorf("matcher: %w", err)
		}

		m = matcher.HeaderMatcher{
			Name:    c.Name,
			Matcher: payloadMatcher,
		}
	case matchconfig.IDMatcherConfig:
		payloadMatcher, err := BuildPayloadMatcher(
			c.Matcher,
		)
		if err != nil {
			return nil, fmt.Errorf("matcher: %w", err)
		}

		m = matcher.IDMatcher{
			Matcher: payloadMatcher,
		}
	case matchconfig.KeyMatcherConfig:
		payloadMatcher, err := BuildPayloadMatcher(
			c.Matcher,
		)
		if err != nil {
			return nil, fmt.Errorf("matcher: %w", err)
		}

		m = matcher.KeyMatcher{
			Matcher: payloadMatcher,
		}
	case matchconfig.EventPayloadMatcherConfig:
		payloadMatcher, err := BuildPayloadMatcher(
			c.Matcher,
		)
		if err != nil {
			return nil, fmt.Errorf("matcher: %w", err)
		}

		m = matcher.EventPayloadMatcher{
			Matcher: payloadMatcher,
		}
	case matchconfig.AndMatcherConfig:
		children, err := buildEventMatchers(
			c.Matchers,
			depth+1,
		)
		if err != nil {
			return nil, err
		}

		m = matcher.AndMatcher{
			Matchers: children,
		}
	case matchconfig.OrMatcherConfig:
		children, err := buildEventMatchers(
			c.Matchers,
			depth+1,
		)
		if err != nil {
			return nil, err
		}

		m = matcher.OrMatcher{
			Matchers: children,
		}
	case matchconfig.NotMatcherConfig:
		child, err := buildEventMatcher(c.Matcher, depth+1)
		if err != nil {
			return nil, fmt.Errorf("matcher: %w", err)
		}

		m = matcher.NotMatcher{
			Matcher: child,
		}
	default:
		return nil, fmt.Errorf(
			"unsupported event matcher config: %T",
			cfg,
		)
	}

	if err := m.Validate(); err != nil {
		return nil, err
	}

	return m, nil
}

func buildEventMatchers(
	configs []matchconfig.EventMatcherConfig,
	depth int,
) ([]matcher.EventMatcher, error) {
	result := make(
		[]matcher.EventMatcher,
		0,
		len(configs),
	)

	for i, cfg := range configs {
		child, err := buildEventMatcher(cfg, depth)
		if err != nil {
			return nil, fmt.Errorf(
				"matchers[%d]: %w", i, err,
			)
		}

		result = append(result, child)
	}

	return result, nil
}
