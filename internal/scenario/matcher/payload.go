package matcher

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"

	runtime "github.com/cucccumba/eventchaos/internal/matcher"
	"github.com/cucccumba/eventchaos/internal/scenario/params"
)

type PayloadMatcherConfig interface {
	payloadMatcherConfig()
}

type ExactMatcherConfig struct {
	Expected []byte
}

func (ExactMatcherConfig) payloadMatcherConfig() {}

type ContainsMatcherConfig struct {
	Expected []byte
}

func (ContainsMatcherConfig) payloadMatcherConfig() {}

type RegexMatcherConfig struct {
	Pattern string
}

func (RegexMatcherConfig) payloadMatcherConfig() {}

type JSONMatcherConfig struct {
	Conditions []JSONConditionConfig
}

func (JSONMatcherConfig) payloadMatcherConfig() {}

type JSONConditionConfig = runtime.JSONCondition

// ValidatePayloadMatcher validates a payload matcher from a scenario.
func ValidatePayloadMatcher(
	parameters map[string]any,
) (PayloadMatcherConfig, error) {
	matcherType, err := params.StringParam(
		parameters,
		"type",
		"",
	)
	if err != nil {
		return nil, err
	}

	switch matcherType {
	case "exact", "contains":
		if err := params.ValidateParams(
			parameters,
			"type",
			"expected",
		); err != nil {
			return nil, err
		}

		if _, exists := parameters["expected"]; !exists {
			return nil, errors.New(
				"expected is required",
			)
		}

		expected, err := params.StringParam(
			parameters,
			"expected",
			"",
		)
		if err != nil {
			return nil, err
		}

		if matcherType == "exact" {
			return ExactMatcherConfig{
				Expected: []byte(expected),
			}, nil
		}

		if expected == "" {
			return nil, errors.New(
				"contains pattern must not be empty",
			)
		}

		return ContainsMatcherConfig{
			Expected: []byte(expected),
		}, nil

	case "regex":
		if err := params.ValidateParams(
			parameters,
			"type",
			"pattern",
		); err != nil {
			return nil, err
		}

		pattern, err := params.StringParam(
			parameters,
			"pattern",
			"",
		)
		if err != nil {
			return nil, err
		}

		if pattern == "" {
			return nil, errors.New(
				"regex pattern is required",
			)
		}

		if _, err := regexp.Compile(pattern); err != nil {
			return nil, errors.New(
				"invalid regex pattern",
			)
		}

		return RegexMatcherConfig{
			Pattern: pattern,
		}, nil

	case "json":
		return validateJSONMatcher(parameters)

	default:
		return nil, errors.New(
			"unsupported payload matcher type",
		)
	}
}

func validateJSONMatcher(
	parameters map[string]any,
) (PayloadMatcherConfig, error) {
	if err := params.ValidateParams(
		parameters,
		"type",
		"match",
	); err != nil {
		return nil, err
	}

	match, err := ValidateJSONConditions(
		parameters,
		"match",
	)
	if err != nil {
		return nil, err
	}

	if len(match) == 0 {
		return nil, errors.New(
			"JSON matcher requires match conditions",
		)
	}

	return JSONMatcherConfig{Conditions: match}, nil
}

// ValidateJSONConditions validates the list of JSON conditions at key.
func ValidateJSONConditions(
	parameters map[string]any,
	key string,
) ([]JSONConditionConfig, error) {
	items, err := params.ListParam(
		parameters,
		key,
	)
	if err != nil {
		return nil, err
	}

	result := make(
		[]JSONConditionConfig,
		0,
		len(items),
	)

	for i, item := range items {
		raw, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf(
				"%s[%d] must be a mapping",
				key, i,
			)
		}

		condition, err := validateJSONCondition(raw)
		if err != nil {
			return nil, fmt.Errorf(
				"%s[%d]: %w",
				key, i, err,
			)
		}

		result = append(result, condition)
	}

	return result, nil
}

func validateJSONCondition(
	parameters map[string]any,
) (JSONConditionConfig, error) {
	var cfg JSONConditionConfig

	if err := params.ValidateParams(
		parameters,
		"path",
		"expected",
	); err != nil {
		return cfg, err
	}

	path, err := params.StringParam(
		parameters,
		"path",
		"",
	)
	if err != nil {
		return cfg, err
	}

	if _, err := runtime.ParseJSONPath(path); err != nil {
		return cfg, err
	}

	expected, exists := parameters["expected"]
	if !exists {
		return cfg, errors.New(
			"expected is required",
		)
	}

	data, err := json.Marshal(expected)
	if err != nil {
		return cfg, errors.New(
			"expected must be a valid JSON value",
		)
	}

	return JSONConditionConfig{
		Path:     path,
		Expected: data,
	}, nil
}
