package config

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

func loadDotEnv(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	lineNumber := 0

	for scanner.Scan() {
		lineNumber++

		line := strings.TrimSpace(scanner.Text())

		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		key, value, found := strings.Cut(line, "=")
		if !found {
			return fmt.Errorf(
				"%s:%d: invalid environment variable",
				path,
				lineNumber,
			)
		}

		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)

		if key == "" {
			return fmt.Errorf(
				"%s:%d: empty variable name",
				path,
				lineNumber,
			)
		}

		// Remove surrounding quotes.
		if len(value) >= 2 {
			first := value[0]
			last := value[len(value)-1]

			if (first == '"' && last == '"') ||
				(first == '\'' && last == '\'') {
				value = value[1 : len(value)-1]
			}
		}

		// Existing environment variables take precedence.
		if _, exists := os.LookupEnv(key); exists {
			continue
		}

		if err := os.Setenv(key, value); err != nil {
			return fmt.Errorf(
				"%s:%d: set environment variable: %w",
				path,
				lineNumber,
				err,
			)
		}
	}

	return scanner.Err()
}
