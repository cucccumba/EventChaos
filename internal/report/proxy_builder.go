package report

import (
	wsproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
)

func mapProxyStats(
	stats wsproxy.ProxyStats,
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

		Termination: mapTermination(
			stats.Termination,
		),
	}
}

func mapDirectionStats(
	stats wsproxy.DirectionStats,
) DirectionExecutionStats {
	return DirectionExecutionStats{
		Seed: stats.Seed,

		ExecutionStats: mapStats(stats.Stats),

		DurationMs: stats.Stats.Duration.Milliseconds(),

		DiscardedReadEvents: stats.DiscardedReadEvents,
		DiscardedReadBytes:  stats.DiscardedReadBytes,
	}
}

func mapTermination(
	termination wsproxy.SessionTermination,
) TerminationReport {
	result := TerminationReport{
		Phase:     string(termination.Phase),
		Reason:    string(termination.Reason),
		Direction: string(termination.Direction),
		Endpoint:  string(termination.Endpoint),
		Operation: string(termination.Operation),
	}

	if termination.CloseCode > 0 {
		code := int(termination.CloseCode)
		result.CloseCode = &code
	}

	return result
}
