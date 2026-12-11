package scenario

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

type EnvLookup func(string) (string, bool)

var envNamePattern = regexp.MustCompile(
	`^[A-Za-z_][A-Za-z0-9_]*$`,
)

func expandEnv(
	input string,
	lookup EnvLookup,
) (string, error) {
	var result strings.Builder

	for i := 0; i < len(input); {
		if input[i] != '$' {
			result.WriteByte(input[i])
			i++
			continue
		}

		if i+1 >= len(input) {
			result.WriteByte('$')
			i++
			continue
		}

		switch input[i+1] {
		case '$':
			result.WriteByte('$')
			i += 2

		case '{':
			start := i + 2
			offset := strings.IndexByte(
				input[start:],
				'}',
			)

			if offset < 0 {
				return "", errors.New(
					"unterminated environment expression",
				)
			}

			end := start + offset

			value, err := resolveEnvExpression(
				input[start:end],
				lookup,
			)
			if err != nil {
				return "", err
			}

			result.WriteString(value)
			i = end + 1

		default:
			result.WriteByte('$')
			i++
		}
	}

	return result.String(), nil
}

func resolveEnvExpression(
	expression string,
	lookup EnvLookup,
) (string, error) {
	name, fallback, hasFallback := strings.Cut(
		expression,
		":-",
	)

	if !envNamePattern.MatchString(name) {
		return "", errors.New(
			"invalid environment variable name",
		)
	}

	if hasFallback && strings.ContainsAny(fallback, "{}") {
		return "", errors.New(
			"nested environment expressions are not supported",
		)
	}

	value, exists := lookup(name)

	if hasFallback && (!exists || value == "") {
		return fallback, nil
	}

	if !exists {
		return "", fmt.Errorf(
			"environment variable %s is not set",
			name,
		)
	}

	return value, nil
}
