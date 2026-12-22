package proxy

import (
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
)

type Stats struct {
	Seed int64

	Duration time.Duration

	SessionStarted  bool
	SessionDuration time.Duration

	DownstreamToUpstream DirectionStats
	UpstreamToDownstream DirectionStats

	Termination Termination
}

type DirectionStats struct {
	Seed  int64
	Stats engine.Stats

	DiscardedReadEvents uint64
	DiscardedReadBytes  int64
}

func (s Stats) TotalInputEvents() uint64 {
	return s.DownstreamToUpstream.Stats.InputEvents +
		s.UpstreamToDownstream.Stats.InputEvents
}

func (s Stats) TotalPublishedEvents() uint64 {
	return s.DownstreamToUpstream.Stats.PublishedEvents +
		s.UpstreamToDownstream.Stats.PublishedEvents
}

type Termination struct {
	Phase TerminationPhase

	Reason    TerminationReason
	Direction Direction
	Endpoint  Endpoint
	Operation Operation

	// Transport holds optional details supplied by the transport.
	Transport any

	Err error
}

func (t Termination) IsNormal() bool {
	return t.Reason.IsNormal()
}

type TerminationReason string

func (r TerminationReason) IsNormal() bool {
	return r == TerminationNormalClose ||
		r == TerminationMaxInputEvents ||
		r == TerminationMaxPublishedEvents
}

const (
	TerminationNormalClose            TerminationReason = "normal_close"
	TerminationCanceled               TerminationReason = "canceled"
	TerminationMaxInputEvents         TerminationReason = "max_input_events"
	TerminationMaxPublishedEvents     TerminationReason = "max_published_events"
	TerminationAcceptTimeout          TerminationReason = "accept_timeout"
	TerminationUpstreamConnectFailure TerminationReason = "upstream_connect_failure"
	TerminationUpstreamConnectTimeout TerminationReason = "upstream_connect_timeout"
)

type Endpoint string

const (
	EndpointDownstream Endpoint = "downstream"
	EndpointUpstream   Endpoint = "upstream"
)

type Operation string

const (
	OperationRead      Operation = "read"
	OperationWrite     Operation = "write"
	OperationTransform Operation = "transform"
	OperationConvert   Operation = "convert"
	OperationDrain     Operation = "drain"
	OperationAccept    Operation = "accept"
	OperationConnect   Operation = "connect"
)

type TerminationPhase string

const (
	PhaseStartup         TerminationPhase = "startup"
	PhaseAccept          TerminationPhase = "accept"
	PhaseUpstreamConnect TerminationPhase = "upstream_connect"
	PhaseSession         TerminationPhase = "session"
)

type Direction string

const (
	DownstreamToUpstream Direction = "downstream_to_upstream"
	UpstreamToDownstream Direction = "upstream_to_downstream"
)
