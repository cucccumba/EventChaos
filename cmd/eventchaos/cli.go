package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/cucccumba/eventchaos/internal/env"
	"github.com/cucccumba/eventchaos/internal/runner"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

const usage = `EventChaos - chaos testing toolkit for event-driven applications.

Usage:
  eventchaos run <scenario.yaml>
  eventchaos validate <scenario.yaml>
  eventchaos version
  eventchaos help

Commands:
  run         Execute a declarative scenario
  validate    Validate a scenario without executing it
  version     Print application version
  help        Show this help message

Options:
  -h, --help      Show help
  --version       Print application version

Running without arguments uses legacy ENV-based configuration.
`

func runCLI(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) error {
	if len(args) == 0 {
		return runLegacy(ctx, stdout, stderr)
	}

	switch args[0] {
	case "run":
		if len(args) != 2 {
			return errors.New(
				"usage: eventchaos run <scenario.yaml>",
			)
		}

		return runScenario(
			ctx,
			args[1],
			stdout,
			stderr,
		)

	case "validate":
		if len(args) != 2 {
			return errors.New(
				"usage: eventchaos validate <scenario.yaml>",
			)
		}

		return validateScenario(
			args[1],
			stdout,
		)

	case "version", "--version":
		if len(args) != 1 {
			return errors.New(
				"usage: eventchaos version",
			)
		}

		_, err := fmt.Fprintf(
			stdout,
			"EventChaos %s\n",
			version,
		)

		return err

	case "help", "-h", "--help":
		if len(args) != 1 {
			return errors.New(
				"usage: eventchaos help",
			)
		}

		_, err := fmt.Fprint(stdout, usage)

		return err

	default:
		return fmt.Errorf(
			"unknown command %q; run eventchaos help",
			args[0],
		)
	}
}

func loadScenarioEnv() error {
	if err := env.LoadDotEnv(".env"); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("load .env: %w", err)
		}
	}

	return nil
}

func runScenario(
	ctx context.Context,
	path string,
	stdout io.Writer,
	stderr io.Writer,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := loadScenarioEnv(); err != nil {
		return err
	}

	result, runErr := runner.RunFile(
		ctx,
		path,
		stdout,
	)

	if result.ScenarioName == "" {
		return runErr
	}

	reportErr := printReport(
		stderr,
		result,
	)

	return errors.Join(runErr, reportErr)
}

func validateScenario(
	path string,
	output io.Writer,
) error {
	if err := loadScenarioEnv(); err != nil {
		return err
	}

	definition, err := scenario.Load(path)
	if err != nil {
		return err
	}

	cfg, err := definition.Validate()
	if err != nil {
		return fmt.Errorf(
			"validate scenario: %w",
			err,
		)
	}

	_, err = fmt.Fprintf(
		output,
		"Scenario %q is valid.\n"+
			"Version: %d\n"+
			"Seed: %d\n"+
			"Transformers: %d\n",
		cfg.Name,
		cfg.Version,
		cfg.Seed,
		len(cfg.Transforms),
	)

	return err
}
