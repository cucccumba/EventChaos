package engine

import "time"

type Stats struct {
	InputEvents     uint64
	PublishedEvents uint64
	Duration        time.Duration
	Transformers    []TransformerStats
}

type TransformerStats struct {
	Name           string
	InputEvents    uint64
	OutputEvents   uint64
	AddedEvents    uint64
	RemovedEvents  uint64
	BufferedEvents uint64
	FailedEvents   uint64
}
