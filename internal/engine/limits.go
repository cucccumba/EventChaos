package engine

import "errors"

type EventLimits struct {
	MaxInputEvents     uint64
	MaxPublishedEvents uint64
}

type TerminationReason string

const (
	SourceExhausted    TerminationReason = "source_exhausted"
	MaxInputEvents     TerminationReason = "max_input_events"
	MaxPublishedEvents TerminationReason = "max_published_events"
	MaxDuration        TerminationReason = "max_duration"
)

// Returning this from emit unwinds both Process and Flush at the final write.
var errPublishedLimit = errors.New("published event limit reached")
