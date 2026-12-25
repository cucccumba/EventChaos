package report

import (
	"context"
	"errors"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/proxy"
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

		Scenario:          result.ScenarioName,
		Status:            status,
		TerminationReason: resolveTerminationReason(result, status),

		StartedAt:  startedAt.UTC(),
		FinishedAt: finishedAt.UTC(),

		DurationMs: finishedAt.
			Sub(startedAt).
			Milliseconds(),

		Error: executionError,
	}

	if result.ScenarioName != "" {
		seed := result.Seed
		report.Seed = &seed
	}

	if result.Mode == runner.ModeProxy {
		report.Mode = string(runner.ModeProxy)

		if result.ProxyStats != nil {
			stats := mapProxyStats(
				*result.ProxyStats,
			)

			report.ProxyStats = &stats
		}
	} else {
		stats := mapStats(result.Stats)
		report.Stats = &stats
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

				Conditional:   transformer.Conditional,
				MatchedEvents: transformer.MatchedEvents,
				SkippedEvents: transformer.SkippedEvents,

				Scheduled:             transformer.Scheduled,
				ScheduleState:         transformer.ScheduleState,
				ScheduleAllowedEvents: transformer.ScheduleAllowedEvents,
				ScheduleSkippedEvents: transformer.ScheduleSkippedEvents,
			},
		)
	}

	return result
}

func TerminationReason(result runner.Result, runErr error) string {
	status, _ := classifyError(runErr)
	return resolveTerminationReason(result, status)
}

func resolveTerminationReason(
	result runner.Result,
	status Status,
) string {
	switch status {
	case StatusFailed:
		return "error"
	case StatusCanceled:
		return "canceled"
	case StatusTimeout:
		return "timeout"
	}

	if result.Stats.TerminationReason == engine.MaxDuration {
		return string(engine.MaxDuration)
	}

	if result.Mode == runner.ModeProxy && result.ProxyStats != nil {
		switch result.ProxyStats.Termination.Reason {
		case proxy.TerminationNormalClose:
			return "peer_closed"
		case proxy.TerminationMaxInputEvents:
			return string(engine.MaxInputEvents)
		case proxy.TerminationMaxPublishedEvents:
			return string(engine.MaxPublishedEvents)
		}
	}

	return string(result.Stats.TerminationReason)
}
