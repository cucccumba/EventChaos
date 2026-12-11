package report

import (
	"context"
	"errors"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/runner"
)

func Build(
	result runner.Result,
	runErr error,
	startedAt time.Time,
	finishedAt time.Time,
) ExecutionReport {
	status, executionError := classifyError(runErr)

	report := ExecutionReport{
		Version: CurrentVersion,

		Scenario: result.ScenarioName,
		Status:   status,

		StartedAt:  startedAt.UTC(),
		FinishedAt: finishedAt.UTC(),

		DurationMs: finishedAt.
			Sub(startedAt).
			Milliseconds(),

		Error: executionError,
		Stats: mapStats(result.Stats),
	}

	if result.ScenarioName != "" {
		seed := result.Seed
		report.Seed = &seed
	}

	return report
}

func classifyError(
	err error,
) (Status, *ExecutionError) {
	switch {
	case err == nil:
		return StatusSuccess, nil

	case errors.Is(err, context.DeadlineExceeded):
		return StatusTimeout, &ExecutionError{
			Code: "deadline_exceeded",
		}

	case errors.Is(err, context.Canceled):
		return StatusCanceled, &ExecutionError{
			Code: "context_canceled",
		}

	default:
		return StatusFailed, &ExecutionError{
			Code: "execution_failed",
		}
	}
}

func mapStats(stats engine.Stats) ExecutionStats {
	result := ExecutionStats{
		InputEvents:     stats.InputEvents,
		PublishedEvents: stats.PublishedEvents,

		Transformers: make(
			[]TransformerStats,
			0,
			len(stats.Transformers),
		),
	}

	for i, transformer := range stats.Transformers {
		result.Transformers = append(
			result.Transformers,
			TransformerStats{
				Index: i,
				Name:  transformer.Name,

				InputEvents:  transformer.InputEvents,
				OutputEvents: transformer.OutputEvents,

				AddedEvents:     transformer.AddedEvents,
				RemovedEvents:   transformer.RemovedEvents,
				BufferedEvents:  transformer.BufferedEvents,
				ReorderedEvents: transformer.ReorderedEvents,
				DelayedEvents:   transformer.DelayedEvents,

				ApplyErrors: transformer.ApplyErrors,
				FlushErrors: transformer.FlushErrors,
			},
		)
	}

	return result
}
