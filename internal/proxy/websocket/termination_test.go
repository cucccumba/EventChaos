package websocket

import (
	"context"
	"errors"
	"io"
	"testing"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestClassifyTermination(t *testing.T) {
	transformErr := errors.New("transform failed")

	tests := []struct {
		name      string
		err       error
		reason    TerminationReason
		direction Direction
		endpoint  Endpoint
		operation Operation
		closeCode ws.StatusCode
	}{
		{
			name:      "context canceled",
			err:       context.Canceled,
			reason:    TerminationCanceled,
			closeCode: -1,
		},
		{
			name:      "deadline exceeded",
			err:       context.DeadlineExceeded,
			reason:    TerminationDeadlineExceeded,
			closeCode: -1,
		},
		{
			name:      "proxy closed",
			err:       ErrProxyClosed,
			reason:    TerminationProxyClosed,
			closeCode: -1,
		},
		{
			name: "downstream normal close",
			err: &DirectionError{
				Direction: DownstreamToUpstream,
				Err: &OperationError{
					Operation: OperationRead,
					Err: ws.CloseError{
						Code: ws.StatusNormalClosure,
					},
				},
			},
			reason:    TerminationNormalClose,
			direction: DownstreamToUpstream,
			endpoint:  EndpointDownstream,
			operation: OperationRead,
			closeCode: ws.StatusNormalClosure,
		},
		{
			name: "upstream going away",
			err: &DirectionError{
				Direction: UpstreamToDownstream,
				Err: &OperationError{
					Operation: OperationRead,
					Err: ws.CloseError{
						Code: ws.StatusGoingAway,
					},
				},
			},
			reason:    TerminationNormalClose,
			direction: UpstreamToDownstream,
			endpoint:  EndpointUpstream,
			operation: OperationRead,
			closeCode: ws.StatusGoingAway,
		},
		{
			name: "upstream unexpected disconnect",
			err: &DirectionError{
				Direction: UpstreamToDownstream,
				Err: &OperationError{
					Operation: OperationRead,
					Err:       io.EOF,
				},
			},
			reason:    TerminationReadFailure,
			direction: UpstreamToDownstream,
			endpoint:  EndpointUpstream,
			operation: OperationRead,
			closeCode: -1,
		},
		{
			name: "downstream write timeout",
			err: &DirectionError{
				Direction: UpstreamToDownstream,
				Err: &OperationError{
					Operation: OperationWrite,
					Err:       context.DeadlineExceeded,
				},
			},
			reason:    TerminationWriteTimeout,
			direction: UpstreamToDownstream,
			endpoint:  EndpointDownstream,
			operation: OperationWrite,
			closeCode: -1,
		},
		{
			name: "buffer overflow",
			err: &DirectionError{
				Direction: DownstreamToUpstream,
				Err: &OperationError{
					Operation: OperationRead,
					Err:       transport.ErrReadQueueFull,
				},
			},
			reason:    TerminationBufferOverflow,
			direction: DownstreamToUpstream,
			endpoint:  EndpointDownstream,
			operation: OperationRead,
			closeCode: -1,
		},
		{
			name: "message too big",
			err: &DirectionError{
				Direction: UpstreamToDownstream,
				Err: &OperationError{
					Operation: OperationRead,
					Err:       ws.ErrMessageTooBig,
				},
			},
			reason:    TerminationMessageTooBig,
			direction: UpstreamToDownstream,
			endpoint:  EndpointUpstream,
			operation: OperationRead,
			closeCode: -1,
		},
		{
			name: "transformer failure",
			err: &DirectionError{
				Direction: UpstreamToDownstream,
				Err:       transformErr,
			},
			reason:    TerminationTransformerFailure,
			direction: UpstreamToDownstream,
			operation: OperationTransform,
			closeCode: -1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual := classifyTermination(tt.err)

			if actual.Reason != tt.reason ||
				actual.Direction != tt.direction ||
				actual.Endpoint != tt.endpoint ||
				actual.Operation != tt.operation ||
				actual.CloseCode != tt.closeCode {
				t.Fatalf(
					"unexpected termination: %+v",
					actual,
				)
			}

			if actual.Err != tt.err {
				t.Fatal("original error was not preserved")
			}
		})
	}
}

func TestTerminationErrorUnwrapping(t *testing.T) {
	original := errors.New("network failure")

	err := &DirectionError{
		Direction: DownstreamToUpstream,
		Err: &OperationError{
			Operation: OperationWrite,
			Err:       original,
		},
	}

	if !errors.Is(err, original) {
		t.Fatal("original error was lost")
	}

	var operationErr *OperationError

	if !errors.As(err, &operationErr) {
		t.Fatal("operation error was lost")
	}

	if operationErr.Operation != OperationWrite {
		t.Fatal("unexpected operation")
	}

	var directionErr *DirectionError

	if !errors.As(err, &directionErr) {
		t.Fatal("direction error was lost")
	}

	if directionErr.Direction != DownstreamToUpstream {
		t.Fatal("unexpected direction")
	}
}
