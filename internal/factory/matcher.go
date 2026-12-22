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
