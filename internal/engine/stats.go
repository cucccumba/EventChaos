package engine

import (
	"time"

	"github.com/cucccumba/eventchaos/internal/metrics"
)

type Stats struct {
	InputEvents       uint64
	PublishedEvents   uint64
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

	metrics.TransformerMetrics
}
