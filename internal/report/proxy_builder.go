package report

import (
	"github.com/cucccumba/eventchaos/internal/proxy"
)

func mapProxyStats(
	stats proxy.Stats,
) ProxyExecutionStats {
	return ProxyExecutionStats{
		DurationMs: stats.Duration.Milliseconds(),

		SessionStarted: stats.SessionStarted,
		SessionDurationMs: stats.SessionDuration.
			Milliseconds(),

		DownstreamToUpstream: mapDirectionStats(
			stats.DownstreamToUpstream,
		),

		UpstreamToDownstream: mapDirectionStats(
			stats.UpstreamToDownstream,
		),

		Termination: MapTermination(
			stats.Termination,
		),
	}
}

func mapDirectionStats(
	stats proxy.DirectionStats,
) DirectionExecutionStats {
	return DirectionExecutionStats{
		Seed: stats.Seed,

		ExecutionStats: mapStats(stats.Stats),

		DurationMs: stats.Stats.Duration.Milliseconds(),

		DiscardedReadEvents: stats.DiscardedReadEvents,
		DiscardedReadBytes:  stats.DiscardedReadBytes,
	}
}

// MapTermination selects the fields shared by JSON and text reports.
func MapTermination(
	termination proxy.Termination,
) TerminationReport {
	result := TerminationReport{
		Phase:     string(termination.Phase),
		Reason:    string(termination.Reason),
		Direction: string(termination.Direction),
		Endpoint:  string(termination.Endpoint),
		Operation: string(termination.Operation),
	}

	if status, ok := termination.Transport.(interface{ CloseCode() int }); ok {
		if code := status.CloseCode(); code > 0 {
			result.CloseCode = &code
		}
	}

	return result
}
