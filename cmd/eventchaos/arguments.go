package main

import (
	"errors"
	"fmt"
	"strings"
)

type runOptions struct {
	ScenarioPath string
	ReportPath   string
}

func parseRunArgs(
	args []string,
) (runOptions, error) {
	var options runOptions

	reportSpecified := false

	for i := 0; i < len(args); i++ {
		arg := args[i]

		switch {
		case arg == "--report":
			if reportSpecified {
				return options, errors.New(
					"--report specified more than once",
				)
			}

			i++

			if i >= len(args) ||
				strings.HasPrefix(args[i], "-") {
				return options, errors.New(
					"--report requires a file path",
				)
			}

			options.ReportPath = args[i]
			reportSpecified = true

		case strings.HasPrefix(arg, "--report="):
			if reportSpecified {
				return options, errors.New(
					"--report specified more than once",
				)
			}

			options.ReportPath = strings.TrimPrefix(
				arg,
				"--report=",
			)

			reportSpecified = true

		case strings.HasPrefix(arg, "-"):
			return options, fmt.Errorf(
				"unknown run option: %s",
				arg,
			)

		default:
			if options.ScenarioPath != "" {
				return options, errors.New(
					"multiple scenario files specified",
				)
			}

			options.ScenarioPath = arg
		}
	}

	if strings.TrimSpace(options.ScenarioPath) == "" {
		return options, errors.New(
			"scenario path is required",
		)
	}

	if reportSpecified &&
		strings.TrimSpace(options.ReportPath) == "" {
		return options, errors.New(
			"report path is required",
		)
	}

	return options, nil
}
