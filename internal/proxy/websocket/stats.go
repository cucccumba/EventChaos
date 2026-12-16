package websocket

import (
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/proxy/websocket/session"
)

type ProxyStats struct {
	Seed int64

	Duration time.Duration

	SessionStarted  bool
	SessionDuration time.Duration

	DownstreamToUpstream DirectionStats
	UpstreamToDownstream DirectionStats

	Termination SessionTermination
}

type DirectionStats struct {
	Seed  int64
	Stats engine.Stats

	DiscardedReadEvents uint64
	DiscardedReadBytes  int64
}

func (s ProxyStats) TotalInputEvents() uint64 {
	return s.DownstreamToUpstream.Stats.InputEvents +
		s.UpstreamToDownstream.Stats.InputEvents
}

func (s ProxyStats) TotalPublishedEvents() uint64 {
	return s.DownstreamToUpstream.Stats.PublishedEvents +
		s.UpstreamToDownstream.Stats.PublishedEvents
}

func (s *DirectionStats) setResult(result session.DirectionResult) {
	s.Stats = result.Stats
	s.DiscardedReadEvents = result.Discarded.Events
	s.DiscardedReadBytes = result.Discarded.Bytes
}
