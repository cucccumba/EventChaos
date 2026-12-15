package websocket

import (
	"context"
	"errors"
	"sync"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type session struct {
	downstream *ws.Conn
	upstream   *ws.Conn

	downstreamReader *transport.Reader
	upstreamReader   *transport.Reader

	downstreamToUpstream *direction
	upstreamToDownstream *direction

	workers sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
	done      chan struct{}

	termination SessionTermination

	downstreamDiscarded transport.BufferStats
	upstreamDiscarded   transport.BufferStats
}

func newSession(
	options Options,
	downstream *ws.Conn,
	upstream *ws.Conn,
	downstreamToUpstreamPipeline *engine.Pipeline,
	upstreamToDownstreamPipeline *engine.Pipeline,
) *session {
	downstreamReader := transport.NewReader(
		options.Downstream.ReadBuffer,
	)

	upstreamReader := transport.NewReader(
		options.Upstream.ReadBuffer,
	)

	return &session{
		downstream: downstream,
		upstream:   upstream,

		downstreamReader: downstreamReader,
		upstreamReader:   upstreamReader,

		downstreamToUpstream: newDirection(
			DownstreamToUpstream,
			downstreamReader,
			upstream,
			options.Upstream.WriteTimeout,
			downstreamToUpstreamPipeline,
		),

		upstreamToDownstream: newDirection(
			UpstreamToDownstream,
			upstreamReader,
			downstream,
			options.Downstream.WriteTimeout,
			upstreamToDownstreamPipeline,
		),

		done: make(chan struct{}),
	}
}

func (s *session) startWorkers(
	ctx context.Context,
	cancel context.CancelCauseFunc,
) {
	s.workers.Add(4)

	go s.runReader(
		s.downstreamReader,
		s.downstream,
		DownstreamToUpstream,
		cancel,
	)

	go s.runReader(
		s.upstreamReader,
		s.upstream,
		UpstreamToDownstream,
		cancel,
	)

	go func() {
		defer s.workers.Done()

		cancel(
			s.downstreamToUpstream.run(ctx),
		)
	}()

	go func() {
		defer s.workers.Done()

		cancel(
			s.upstreamToDownstream.run(ctx),
		)
	}()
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
	downstream *ws.Conn,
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

func (s *session) runReader(
	reader *transport.Reader,
	conn *ws.Conn,
	direction Direction,
	cancel context.CancelCauseFunc,
) {
	defer s.workers.Done()

	err := reader.Run(conn)

	if err == nil {
		err = errors.New(
			"websocket reader stopped unexpectedly",
		)
	}

	cancel(&DirectionError{
		Direction: direction,
		Err: &OperationError{
			Operation: OperationRead,
			Err:       err,
		},
	})
}

// releaseResources releases runtime references after
// all session workers have terminated.
func (s *session) releaseResources() {
	s.downstream = nil
	s.upstream = nil

	s.downstreamReader = nil
	s.upstreamReader = nil
}
