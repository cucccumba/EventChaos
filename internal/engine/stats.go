package engine

import (
	"time"

	"github.com/cucccumba/eventchaos/internal/metrics"
)

type Stats struct {
	InputEvents         uint64
	PublishedEvents     uint64
	DiscardedReadEvents uint64
	DiscardedReadBytes  uint64

	Duration          time.Duration
	Transformers      []TransformerStats
	TerminationReason TerminationReason
}

type TransformerStats struct {
	Name         string
	InputEvents  uint64
	OutputEvents uint64
	ApplyErrors  uint64
	FlushErrors  uint64

	Conditional   bool
	MatchedEvents uint64
	SkippedEvents uint64

	Scheduled             bool
	ScheduleState         string
	ScheduleAllowedEvents uint64
	ScheduleSkippedEvents uint64

	metrics.TransformerMetrics
}

func (s *Stats) discardReadResult(result readResult) {
	if result.err != nil {
		return
	}

	s.DiscardedReadEvents++
	s.DiscardedReadBytes += uint64(len(result.event.Payload))
}
