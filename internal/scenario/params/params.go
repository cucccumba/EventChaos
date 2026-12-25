package params

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

func ValidateParams(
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

func StringParam(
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

func IntParam(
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

func FloatParam(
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

func DurationParam(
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

func ProbabilityParam(
	params map[string]any,
	defaultValue float64,
) (float64, error) {
	value, err := FloatParam(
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

func BoolParam(
	params map[string]any,
	key string,
	defaultValue bool,
) (bool, error) {
	value, exists := params[key]
	if !exists {
		return defaultValue, nil
	}

	result, ok := value.(bool)
	if !ok {
		return false, fmt.Errorf(
			"%s must be a boolean", key,
		)
	}

	return result, nil
}

func MapParam(
	params map[string]any,
	key string,
) (map[string]any, error) {
	value, exists := params[key]
	if !exists {
		return nil, nil
	}

	result, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf(
			"%s must be a mapping", key,
		)
	}

	return result, nil
}

func StringMapParam(
	params map[string]any,
	key string,
) (map[string]string, error) {
	value, exists := params[key]
	if !exists {
		return nil, nil
	}

	raw, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf(
			"%s must be a mapping",
			key,
		)
	}

	result := make(map[string]string, len(raw))

	for name, value := range raw {
		str, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf(
				"%s values must be strings",
				key,
			)
		}

		result[name] = str
	}

	return result, nil
}

func Int64Param(
	params map[string]any,
	key string,
	defaultValue int64,
) (int64, error) {
	value, exists := params[key]
	if !exists {
		return defaultValue, nil
	}

	switch v := value.(type) {
	case int:
		return int64(v), nil

	case int64:
		return v, nil

	case uint64:
		if v <= math.MaxInt64 {
			return int64(v), nil
		}
	}

	return 0, fmt.Errorf(
		"%s must be a valid int64",
		key,
	)
}

func ListParam(
	params map[string]any,
	key string,
) ([]any, error) {
	value, exists := params[key]
	if !exists {
		return nil, nil
	}

	result, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf(
			"%s must be a sequence",
			key,
		)
	}

	return result, nil
}

func StringListParam(
	parameters map[string]any,
	key string,
) ([]string, error) {
	values, err := ListParam(parameters, key)
	if err != nil {
		return nil, err
	}

	if values == nil {
		return nil, nil
	}

	result := make([]string, 0, len(values))

	for i, value := range values {
		str, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf(
				"%s[%d] must be a string",
				key, i,
			)
		}

		result = append(result, str)
	}

	return result, nil
}

func Uint64Param(
	params map[string]any,
	key string,
	defaultValue uint64,
) (uint64, error) {
	value, exists := params[key]
	if !exists {
		return defaultValue, nil
	}

	switch v := value.(type) {
	case int:
		if v >= 0 {
			return uint64(v), nil
		}

	case int64:
		if v >= 0 {
			return uint64(v), nil
		}

	case uint64:
		return v, nil

	case uint:
		return uint64(v), nil
	}

	return 0, fmt.Errorf(
		"%s must be a non-negative integer",
		key,
	)
}
