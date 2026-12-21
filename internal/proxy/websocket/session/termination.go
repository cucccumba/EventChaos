package session

import (
	"context"
	"errors"
	"fmt"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/proxy"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

var ErrProxyClosed = errors.New("websocket proxy is closed")

type TerminationReason = proxy.TerminationReason

const (
	TerminationNormalClose                          = proxy.TerminationNormalClose
	TerminationCanceled                             = proxy.TerminationCanceled
	TerminationDeadlineExceeded   TerminationReason = "deadline_exceeded"
	TerminationProxyClosed        TerminationReason = "proxy_closed"
	TerminationBufferOverflow     TerminationReason = "buffer_overflow"
	TerminationMessageTooBig      TerminationReason = "message_too_big"
	TerminationReadFailure        TerminationReason = "read_failure"
	TerminationWriteFailure       TerminationReason = "write_failure"
	TerminationWriteTimeout       TerminationReason = "write_timeout"
	TerminationDrainTimeout       TerminationReason = "drain_timeout"
	TerminationTransformerFailure TerminationReason = "transformer_failure"
	TerminationUnexpectedClose    TerminationReason = "unexpected_close"
	TerminationInternalFailure    TerminationReason = "internal_failure"
	TerminationMaxInputEvents                       = proxy.TerminationMaxInputEvents
	TerminationMaxPublishedEvents                   = proxy.TerminationMaxPublishedEvents
)

type Endpoint = proxy.Endpoint

const (
	EndpointDownstream = proxy.EndpointDownstream
	EndpointUpstream   = proxy.EndpointUpstream
)

type Operation = proxy.Operation

const (
	OperationRead      = proxy.OperationRead
	OperationWrite     = proxy.OperationWrite
	OperationTransform = proxy.OperationTransform
	OperationConvert   = proxy.OperationConvert
	OperationDrain     = proxy.OperationDrain
)

type OperationError struct {
	Operation Operation
	Err       error
}

func (e *OperationError) Error() string {
	var closeErr ws.CloseError

	if errors.As(e.Err, &closeErr) {
		return fmt.Sprintf(
			"%s websocket event: close status %d",
			e.Operation,
			closeErr.Code,
		)
	}

	return fmt.Sprintf(
		"%s websocket event: %v",
		e.Operation,
		e.Err,
	)
}

func (e *OperationError) Unwrap() error {
	return e.Err
}

type DirectionError struct {
	Direction Direction
	Err       error
}

func (e *DirectionError) Error() string {
	return fmt.Sprintf(
		"%s: %v",
		e.Direction,
		e.Err,
	)
}

func (e *DirectionError) Unwrap() error {
	return e.Err
}

type SessionTermination struct {
	Phase TerminationPhase

	Reason    TerminationReason
	Direction Direction
	Endpoint  Endpoint
	Operation Operation

	CloseCode ws.StatusCode

	Err error
}

type TerminationPhase = proxy.TerminationPhase

const (
	PhaseStartup         = proxy.PhaseStartup
	PhaseAccept          = proxy.PhaseAccept
	PhaseUpstreamConnect = proxy.PhaseUpstreamConnect
	PhaseSession         = proxy.PhaseSession
)

func (t SessionTermination) IsNormal() bool {
	return t.Reason.IsNormal()
}

func operationEndpoint(
	direction Direction,
	operation Operation,
) Endpoint {
	switch direction {
	case DownstreamToUpstream:
		switch operation {
		case OperationRead, OperationDrain:
			return EndpointDownstream

		case OperationWrite:
			return EndpointUpstream
		}

	case UpstreamToDownstream:
		switch operation {
		case OperationRead, OperationDrain:
			return EndpointUpstream

		case OperationWrite:
			return EndpointDownstream
		}
	}

	return ""
}

func ClassifyTermination(
	err error,
) SessionTermination {
	result := SessionTermination{
		Reason:    TerminationInternalFailure,
		CloseCode: -1,
		Err:       err,
	}

	var directionErr *DirectionError

	if errors.As(err, &directionErr) {
		result.Direction = directionErr.Direction
	}

	var operationErr *OperationError

	if errors.As(err, &operationErr) {
		result.Operation = operationErr.Operation
	}

	result.Endpoint = operationEndpoint(
		result.Direction,
		result.Operation,
	)

	switch {
	case errors.Is(err, ErrProxyClosed):
		result.Reason = TerminationProxyClosed
		return result

	case errors.Is(err, context.Canceled):
		result.Reason = TerminationCanceled
		return result

	case errors.Is(err, context.DeadlineExceeded):
		switch result.Operation {
		case OperationWrite:
			result.Reason = TerminationWriteTimeout
		case OperationDrain:
			result.Reason = TerminationDrainTimeout
		default:
			result.Reason = TerminationDeadlineExceeded
		}

		return result

	case errors.Is(err, transport.ErrReadQueueFull):
		result.Reason = TerminationBufferOverflow
		return result

	case errors.Is(err, ws.ErrMessageTooBig):
		result.Reason = TerminationMessageTooBig
		return result

	case errors.Is(err, errInputLimit):
		result.Reason = TerminationMaxInputEvents
		return result

	case errors.Is(err, errPublishedLimit):
		result.Reason = TerminationMaxPublishedEvents
		return result
	}

	if result.Operation == OperationRead ||
		result.Operation == OperationWrite {
		result.CloseCode = ws.CloseStatus(err)

		switch result.CloseCode {
		case ws.StatusNormalClosure,
			ws.StatusGoingAway:

			result.Reason = TerminationNormalClose
			return result

		case -1:
			// No WebSocket close status.

		default:
			result.Reason = TerminationUnexpectedClose
			return result
		}
	}

	switch result.Operation {
	case OperationRead:
		result.Reason = TerminationReadFailure

	case OperationWrite:
		result.Reason = TerminationWriteFailure

	case OperationConvert:
		result.Reason = TerminationInternalFailure

	default:
		if result.Direction != "" {
			result.Operation = OperationTransform
			result.Reason = TerminationTransformerFailure
		}
	}

	return result
}
