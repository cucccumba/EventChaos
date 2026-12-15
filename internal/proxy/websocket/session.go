package websocket

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type session struct {
	downstream *ws.Conn
	upstream   *ws.Conn

	downstreamReader   *transport.Reader
	downstreamFinished context.Context
	upstreamReader     *transport.Reader

	downstreamToUpstream *direction
	upstreamToDownstream *direction

	workers      sync.WaitGroup
	drainTimeout time.Duration

	closeOnce sync.Once
	closeErr  error
	done      chan struct{}

	termination SessionTermination

	downstreamDiscarded transport.BufferStats
	upstreamDiscarded   transport.BufferStats
}

func newSession(
	options Options,
	downstream *acceptedDownstream,
	upstream *ws.Conn,
	downstreamToUpstreamPipeline *engine.Pipeline,
	upstreamToDownstreamPipeline *engine.Pipeline,
) *session {
	if options.DrainTimeout == 0 {
		options.DrainTimeout = defaultDrainTimeout
	}
	upstreamReader := transport.NewReader(
		options.Upstream.ReadBuffer,
	)

	return &session{
		downstream: downstream.conn,
		upstream:   upstream,

		downstreamReader:   downstream.reader,
		downstreamFinished: downstream.finished,
		upstreamReader:     upstreamReader,

		downstreamToUpstream: newDirection(
			DownstreamToUpstream,
			downstream.reader,
			upstream,
			options.Upstream.WriteTimeout,
			downstreamToUpstreamPipeline,
		),

		upstreamToDownstream: newDirection(
			UpstreamToDownstream,
			upstreamReader,
			downstream.conn,
			options.Downstream.WriteTimeout,
			upstreamToDownstreamPipeline,
		),

		done:         make(chan struct{}),
		drainTimeout: options.DrainTimeout,
	}
}

func (s *session) startWorkers(
	ctx context.Context,
	cancel context.CancelCauseFunc,
) {
	requests, stopRequests := context.WithCancel(ctx)
	responses, stopResponses := context.WithCancel(ctx)

	s.workers.Go(func() {
		err := s.upstreamReader.Run(s.upstream)
		s.finishRead(responses, UpstreamToDownstream, err, stopRequests, cancel)
	})
	s.workers.Go(func() {
		<-s.downstreamFinished.Done()
		s.finishRead(requests, DownstreamToUpstream, context.Cause(s.downstreamFinished), stopResponses, cancel)
	})
	s.startForwarder(requests, s.downstreamToUpstream, cancel)
	s.startForwarder(responses, s.upstreamToDownstream, cancel)
}

func (s *session) shutdown(
	policy closePolicy,
) error {
	s.closeOnce.Do(func() {
		if policy.mode == closeGraceful {
			switch policy.endpoint {
			case EndpointDownstream:
				s.closeErr = errors.Join(
					closeConnection(s.upstream),
					gracefulCloseConnection(
						s.downstream,
						policy.code,
					),
				)

				return

			case EndpointUpstream:
				s.closeErr = errors.Join(
					closeConnection(s.downstream),
					gracefulCloseConnection(
						s.upstream,
						policy.code,
					),
				)

				return
			}
		}

		s.closeErr = errors.Join(
			closeConnection(s.downstream),
			closeConnection(s.upstream),
		)
	})

	return s.closeErr
}

func (s *session) wait() error {
	<-s.done

	return s.closeErr
}

func (s *session) Run(
	ctx context.Context,
	cancel context.CancelCauseFunc,
) error {
	defer close(s.done)

	s.startWorkers(
		ctx,
		cancel,
	)

	<-ctx.Done()

	cause := context.Cause(ctx)

	s.termination = classifyTermination(cause)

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

func (p *Proxy) createSession(
	ctx context.Context,
	downstream *acceptedDownstream,
	upstream *ws.Conn,
) (*session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, ErrProxyClosed
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s := newSession(
		p.options,
		downstream,
		upstream,
		p.downstreamToUpstreamPipeline,
		p.upstreamToDownstreamPipeline,
	)

	p.session = s

	p.downstream = nil
	p.upstream = nil

	p.downstreamToUpstreamPipeline = nil
	p.upstreamToDownstreamPipeline = nil

	return s, nil
}

func (s *session) collectStats(
	stats *ProxyStats,
) {
	stats.DownstreamToUpstream.Stats =
		s.downstreamToUpstream.stats

	stats.UpstreamToDownstream.Stats =
		s.upstreamToDownstream.stats

	stats.DownstreamToUpstream.DiscardedReadEvents =
		s.downstreamDiscarded.Events

	stats.DownstreamToUpstream.DiscardedReadBytes =
		s.downstreamDiscarded.Bytes

	stats.UpstreamToDownstream.DiscardedReadEvents =
		s.upstreamDiscarded.Events

	stats.UpstreamToDownstream.DiscardedReadBytes =
		s.upstreamDiscarded.Bytes
}

func (s *session) startForwarder(
	ctx context.Context,
	forward *direction,
	cancel context.CancelCauseFunc,
) {
	s.workers.Go(func() {
		err := forward.run(ctx)
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return
		}
		// A write racing a close handshake can see a closed socket
		// before its reader reports the peer's close code.
		var op *OperationError
		if errors.As(err, &op) && op.Operation == OperationWrite &&
			errors.Is(op.Err, net.ErrClosed) {
			return
		}
		cancel(err)
	})
}

func (s *session) finishRead(
	ctx context.Context, direction Direction, err error,
	stopReverse context.CancelFunc, cancel context.CancelCauseFunc,
) {
	cause := &DirectionError{
		Direction: direction,
		Err:       &OperationError{Operation: OperationRead, Err: err},
	}
	if ws.CloseStatus(err) == ws.StatusNormalClosure {
		stopReverse()
		// Next returns this close error after the last queued event.
		// The forwarder then ends the session without invoking Flush.
		timer := time.NewTimer(s.drainTimeout)
		defer timer.Stop()
		select {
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
func (s *session) releaseResources() {
	s.downstream = nil
	s.upstream = nil

	s.downstreamReader = nil
	s.downstreamFinished = nil
	s.upstreamReader = nil
}
