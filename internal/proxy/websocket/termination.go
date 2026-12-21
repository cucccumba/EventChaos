package websocket

import (
	"context"
	"errors"

	"github.com/cucccumba/eventchaos/internal/proxy"
	"github.com/cucccumba/eventchaos/internal/proxy/websocket/session"
)

const (
	TerminationNormalClose        = session.TerminationNormalClose
	TerminationCanceled           = session.TerminationCanceled
	TerminationDeadlineExceeded   = session.TerminationDeadlineExceeded
	TerminationProxyClosed        = session.TerminationProxyClosed
	TerminationBufferOverflow     = session.TerminationBufferOverflow
	TerminationMessageTooBig      = session.TerminationMessageTooBig
	TerminationReadFailure        = session.TerminationReadFailure
	TerminationWriteFailure       = session.TerminationWriteFailure
	TerminationWriteTimeout       = session.TerminationWriteTimeout
	TerminationDrainTimeout       = session.TerminationDrainTimeout
	TerminationTransformerFailure = session.TerminationTransformerFailure
	TerminationUnexpectedClose    = session.TerminationUnexpectedClose
	TerminationInternalFailure    = session.TerminationInternalFailure
	TerminationMaxInputEvents     = session.TerminationMaxInputEvents
	TerminationMaxPublishedEvents = session.TerminationMaxPublishedEvents
)

const (
	EndpointDownstream = session.EndpointDownstream
	EndpointUpstream   = session.EndpointUpstream
)

const (
	OperationRead      = session.OperationRead
	OperationWrite     = session.OperationWrite
	OperationTransform = session.OperationTransform
	OperationConvert   = session.OperationConvert
	OperationDrain     = session.OperationDrain
)

const (
	OperationAccept  = proxy.OperationAccept
	OperationConnect = proxy.OperationConnect
)

const (
	PhaseStartup         = session.PhaseStartup
	PhaseAccept          = session.PhaseAccept
	PhaseUpstreamConnect = session.PhaseUpstreamConnect
	PhaseSession         = session.PhaseSession
)

const (
	TerminationAcceptTimeout = proxy.TerminationAcceptTimeout

	TerminationUpstreamConnectFailure = proxy.TerminationUpstreamConnectFailure

	TerminationUpstreamConnectTimeout = proxy.TerminationUpstreamConnectTimeout
)

const (
	DownstreamToUpstream = session.DownstreamToUpstream
	UpstreamToDownstream = session.UpstreamToDownstream
)

type (
	Direction          = session.Direction
	TerminationReason  = session.TerminationReason
	Endpoint           = session.Endpoint
	Operation          = session.Operation
	OperationError     = session.OperationError
	DirectionError     = session.DirectionError
	SessionTermination = session.SessionTermination
	TerminationPhase   = session.TerminationPhase
)

func classifyPreSessionTermination(
	phase TerminationPhase,
	err error,
	externalCancellation bool,
) SessionTermination {
	result := session.ClassifyTermination(err)

	result.Phase = phase

	if externalCancellation ||
		errors.Is(err, ErrProxyClosed) ||
		errors.Is(err, context.Canceled) {
		return result
	}

	switch phase {
	case PhaseAccept:
		result.Endpoint = EndpointDownstream
		result.Operation = OperationAccept

		if errors.Is(err, context.DeadlineExceeded) {
			result.Reason = TerminationAcceptTimeout
		}

	case PhaseUpstreamConnect:
		result.Endpoint = EndpointUpstream
		result.Operation = OperationConnect

		if errors.Is(err, context.DeadlineExceeded) {
			result.Reason =
				TerminationUpstreamConnectTimeout
		} else {
			result.Reason =
				TerminationUpstreamConnectFailure
		}
	}

	return result
}
