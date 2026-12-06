package metrics

type TransformerMetrics struct {
	AddedEvents     uint64
	RemovedEvents   uint64
	BufferedEvents  uint64
	ReorderedEvents uint64
	DelayedEvents   uint64
}
