package session

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Session struct {
	downstream *ws.Conn
	upstream   *ws.Conn

	downstreamReader   *transport.Reader
	downstreamFinished context.Context
	upstreamReader     *transport.Reader

	downstreamToUpstream *direction
	upstreamToDownstream *direction

	workers      sync.WaitGroup
	drainTimeout time.Duration

	budget *EventBudget

	closeOnce           sync.Once
	closeErr            error
	done                chan struct{}
	completedForwarders atomic.Uint32

	termination SessionTermination

	downstreamDiscarded transport.BufferStats
	upstreamDiscarded   transport.BufferStats
}

type Peer struct {
	Conn         *ws.Conn
	Reader       *transport.Reader
	WriteTimeout time.Duration
}

func New(
	downstream, upstream Peer,
	downstreamFinished context.Context,
	drainTimeout time.Duration,
	downstreamToUpstreamPipeline *engine.Pipeline,
	upstreamToDownstreamPipeline *engine.Pipeline,
	maxInputEvents uint64,
	maxPublishedEvents uint64,
) *Session {

	budget := NewEventBudget(
		maxInputEvents,
		maxPublishedEvents,
	)
	return &Session{
		downstream: downstream.Conn,
		upstream:   upstream.Conn,

		downstreamReader:   downstream.Reader,
		downstreamFinished: downstreamFinished,
		upstreamReader:     upstream.Reader,

		downstreamToUpstream: newDirection(
			DownstreamToUpstream,
			downstream.Reader,
			upstream.Conn,
			upstream.WriteTimeout,
			downstreamToUpstreamPipeline,
			budget,
		),

		upstreamToDownstream: newDirection(
			UpstreamToDownstream,
			upstream.Reader,
			downstream.Conn,
			downstream.WriteTimeout,
			upstreamToDownstreamPipeline,
			budget,
		),

		done:         make(chan struct{}),
		drainTimeout: drainTimeout,

		budget: budget,
	}
}

func (s *Session) startWorkers(
	ctx context.Context,
	cancel context.CancelCauseFunc,
) {
	requests, stopRequests := context.WithCancel(ctx)
	responses, stopResponses := context.WithCancel(ctx)

	s.workers.Go(func() {
		err := s.upstreamReader.Run(s.upstream)
		s.finishRead(responses, s.upstreamToDownstream, err, stopRequests, cancel)
	})
	s.workers.Go(func() {
		<-s.downstreamFinished.Done()
		s.finishRead(requests, s.downstreamToUpstream, context.Cause(s.downstreamFinished), stopResponses, cancel)
	})
	s.startForwarder(requests, s.downstreamToUpstream, cancel)
	s.startForwarder(responses, s.upstreamToDownstream, cancel)
}

func (s *Session) shutdown(
	policy closePolicy,
) error {
	s.closeOnce.Do(func() {
		if policy.mode == closeGraceful {
			switch policy.endpoint {
			case EndpointDownstream:
				s.closeErr = errors.Join(
					CloseConnection(s.upstream),
					gracefulCloseConnection(
						s.downstream,
						policy.code,
					),
				)

				return

			case EndpointUpstream:
				s.closeErr = errors.Join(
					CloseConnection(s.downstream),
					gracefulCloseConnection(
						s.upstream,
						policy.code,
					),
				)

				return
			}
		}

		s.closeErr = errors.Join(
			CloseConnection(s.downstream),
			CloseConnection(s.upstream),
		)
	})

	return s.closeErr
}

func (s *Session) Wait() error {
	<-s.done

	return s.closeErr
}

func (s *Session) Run(parent context.Context) error {
	defer close(s.done)
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)

	s.budget.cancelSession = cancel

	s.downstreamReader.DiscardIncomingAfter(
		s.budget.inputCtx.Done(),
	)

	s.upstreamReader.DiscardIncomingAfter(
		s.budget.inputCtx.Done(),
	)

	s.startWorkers(
		ctx,
		cancel,
	)

	<-ctx.Done()

	cause := context.Cause(ctx)

	s.termination = ClassifyTermination(cause)
	s.termination.Phase = PhaseSession

	policy := selectClosePolicy(
		s.termination,
	)

	_ = s.shutdown(policy)

	s.workers.Wait()

	s.downstreamDiscarded =
		s.downstreamReader.DiscardBuffered()

	s.upstreamDiscarded =
		s.upstreamReader.DiscardBuffered()

	s.releaseResources()

	if s.termination.IsNormal() {
		return nil
	}

	return cause
}

// TODO: Ensure that suppressing net.ErrClosed from a
// forwarder always results in a terminal reader notification.
func (s *Session) startForwarder(
	ctx context.Context,
	forward *direction,
	cancel context.CancelCauseFunc,
) {
	s.workers.Go(func() {
		defer close(forward.done)
		err := forward.run(ctx)

		if err == nil &&
			s.budget.inputCtx.Err() != nil {

			if ctx.Err() != nil {
				return
			}

			if s.completedForwarders.Add(1) == 2 {
				cancel(errInputLimit)
			}

			return
		}

		if ctx.Err() != nil &&
			errors.Is(err, context.Cause(ctx)) {
			return
		}

		var op *OperationError
		if errors.As(err, &op) &&
			op.Operation == OperationWrite &&
			errors.Is(op.Err, net.ErrClosed) {
			return
		}

		cancel(err)
	})
}

func (s *Session) finishRead(
	ctx context.Context, forward *direction, err error,
	stopReverse context.CancelFunc, cancel context.CancelCauseFunc,
) {
	cause := &DirectionError{
		Direction: forward.name,
		Err:       &OperationError{Operation: OperationRead, Err: err},
	}
	if ws.CloseStatus(err) == ws.StatusNormalClosure {
		stopReverse()
		timer := time.NewTimer(s.drainTimeout)
		defer timer.Stop()
		select {
		case <-forward.done:
		case <-ctx.Done():
			// The session ended or the receiving peer also closed.
		case <-timer.C:
			cause.Err = &OperationError{
				Operation: OperationDrain,
				Err:       context.DeadlineExceeded,
			}
		}
	}
	cancel(cause)
}

// releaseResources releases runtime references after
// all session workers have terminated.
func (s *Session) releaseResources() {
	s.downstream = nil
	s.upstream = nil

	s.downstreamReader = nil
	s.downstreamFinished = nil
	s.upstreamReader = nil
}

type DirectionResult struct {
	Stats     engine.Stats
	Discarded transport.BufferStats
}

func (d *direction) result(
	discarded transport.BufferStats,
) DirectionResult {
	stats := d.stats
	stats.Transformers = slices.Clone(stats.Transformers)

	discarded.Events += d.discarded.Events
	discarded.Bytes += d.discarded.Bytes

	discarded.Events += stats.DiscardedReadEvents
	discarded.Bytes += int64(stats.DiscardedReadBytes)

	return DirectionResult{
		Stats:     stats,
		Discarded: discarded,
	}
}

type Result struct {
	DownstreamToUpstream DirectionResult
	UpstreamToDownstream DirectionResult
	Termination          SessionTermination
}

// Result waits for the session to finish and returns a copy of its final statistics.
func (s *Session) Result() Result {
	<-s.done
	return Result{
		DownstreamToUpstream: s.downstreamToUpstream.result(s.downstreamDiscarded),
		UpstreamToDownstream: s.upstreamToDownstream.result(s.upstreamDiscarded),
		Termination:          s.termination,
	}
}
