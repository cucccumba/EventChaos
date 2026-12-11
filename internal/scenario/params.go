package scenario

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

func validateParams(
	params map[string]any,
	allowed ...string,
) error {
	keys := make(map[string]struct{}, len(allowed))

	for _, key := range allowed {
		keys[key] = struct{}{}
	}

	var unknown []string

	for key := range params {
		if _, ok := keys[key]; !ok {
			unknown = append(unknown, key)
		}
	}

	if len(unknown) > 0 {
		sort.Strings(unknown)

		return fmt.Errorf(
			"unknown parameters: %s",
			strings.Join(unknown, ", "),
		)
	}

	return nil
}

func stringParam(
	params map[string]any,
	key string,
	defaultValue string,
) (string, error) {
	value, exists := params[key]
	if !exists {
		return defaultValue, nil
	}

	result, ok := value.(string)
	if !ok {
		return "", fmt.Errorf(
			"%s must be a string", key,
		)
	}

	return result, nil
}

func intParam(
	params map[string]any,
	key string,
	defaultValue int,
) (int, error) {
	value, exists := params[key]
	if !exists {
		return defaultValue, nil
	}

	result, ok := value.(int)
	if !ok {
		return 0, fmt.Errorf(
			"%s must be an integer", key,
		)
	}

	return result, nil
}

func floatParam(
	params map[string]any,
	key string,
	defaultValue float64,
) (float64, error) {
	value, exists := params[key]
	if !exists {
		return defaultValue, nil
	}

	switch v := value.(type) {
	case float64:
		return v, nil
	case int:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case uint64:
		return float64(v), nil
	default:
		return 0, fmt.Errorf(
			"%s must be a number", key,
		)
	}
}

func durationParam(
	params map[string]any,
	key string,
	defaultValue time.Duration,
) (time.Duration, error) {
	value, exists := params[key]
	if !exists {
		return defaultValue, nil
	}

	raw, ok := value.(string)
	if !ok {
		return 0, fmt.Errorf(
			"%s must be a duration string", key,
		)
	}

	result, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf(
			"invalid %s: %w", key, err,
		)
	}

	return result, nil
}

func probabilityParam(
	params map[string]any,
	defaultValue float64,
) (float64, error) {
	value, err := floatParam(
		params, "probability", defaultValue,
	)
	if err != nil {
		return 0, err
	}

	if math.IsNaN(value) || value < 0 || value > 1 {
		return 0, fmt.Errorf(
			"probability must be between 0 and 1",
		)
	}

	return value, nil
}
