package websocket

import (
	"fmt"
	"path"
	"strings"
)

func ValidateOriginPatterns(
	patterns []string,
) error {
	for i, pattern := range patterns {
		if pattern == "" {
			return fmt.Errorf(
				"origin pattern %d must not be empty",
				i,
			)
		}

		if strings.ContainsAny(
			pattern,
			" \t\r\n",
		) {
			return fmt.Errorf(
				"origin pattern %d contains whitespace",
				i,
			)
		}

		if _, err := path.Match(
			pattern,
			"",
		); err != nil {
			return fmt.Errorf(
				"invalid origin pattern %d: %w",
				i,
				err,
			)
		}
	}

	return nil
}
