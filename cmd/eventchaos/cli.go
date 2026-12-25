package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/cucccumba/eventchaos/internal/env"
	"github.com/cucccumba/eventchaos/internal/report"
	"github.com/cucccumba/eventchaos/internal/runner"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

const usage = `EventChaos - chaos testing toolkit for event-driven applications.

Usage:
  eventchaos run <scenario.yaml> [--report <file>]
  eventchaos validate <scenario.yaml>
  eventchaos version
  eventchaos help

Run options:
  --report <file>   Write a JSON execution report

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
		options, err := parseRunArgs(args[1:])
		if err != nil {
			return fmt.Errorf(
				"usage: eventchaos run <scenario.yaml> "+
					"[--report <file>]: %w",
				err,
			)
		}

		return runScenario(
			ctx,
			options,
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
			getVersion(),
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
	options runOptions,
	stdout io.Writer,
	stderr io.Writer,
) error {
	var reportFile *os.File
	if options.ReportPath != "" {
		var err error
		reportFile, err = report.CreateFile(options.ReportPath)
		if err != nil {
			return err
		}
	}

	startedAt := time.Now()

	result, runErr := executeScenario(
		ctx,
		options.ScenarioPath,
		stdout,
		stderr,
	)

	finishedAt := time.Now()

	var humanReportErr error
	var jsonReportErr error

	if result.ScenarioName != "" {
		result.TotalDuration = finishedAt.Sub(startedAt)
		humanReportErr = printReport(
			stderr,
			result,
			runErr,
		)
	}

	if reportFile != nil {
		executionReport := report.Build(
			result,
			runErr,
			startedAt,
			finishedAt,
		)

		jsonReportErr = report.WriteReservedFile(
			reportFile,
			executionReport,
		)
	}

	return errors.Join(
		runErr,
		humanReportErr,
		jsonReportErr,
	)
}

func executeScenario(
	ctx context.Context,
	path string,
	output io.Writer,
	diagnostics io.Writer,
) (runner.Result, error) {
	if err := ctx.Err(); err != nil {
		return runner.Result{}, err
	}

	if err := loadScenarioEnv(); err != nil {
		return runner.Result{}, err
	}

	return runner.RunFileWithOptions(
		ctx,
		path,
		output,
		runner.Options{
			OnProxyListening: func(url string) error {
				_, err := fmt.Fprintf(
					diagnostics,
					"WebSocket proxy listening at %s\n"+
						"Waiting for downstream client...\n",
					url,
				)

				return err
			},
		},
	)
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

	if proxy, ok := cfg.Proxy.(scenario.WebSocketProxyConfig); ok {
		_, err := fmt.Fprintf(
			output,
			"Scenario %q is valid.\n"+
				"Version: %d\n"+
				"Seed: %d\n"+
				"Mode: proxy\n"+
				"Proxy type: websocket\n"+
				"Downstream to upstream transformers: %d\n"+
				"Upstream to downstream transformers: %d\n",
			cfg.Name,
			cfg.Version,
			cfg.Seed,
			len(proxy.DownstreamToUpstream.Transforms),
			len(proxy.UpstreamToDownstream.Transforms),
		)

		return err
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
