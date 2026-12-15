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

	termination SessionTermination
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
	}
}

func (s *session) startWorkers(
	ctx context.Context,
	cancel context.CancelCauseFunc,
) {
	s.workers.Add(4)

	go func() {
		defer s.workers.Done()

		s.downstreamReader.Run(
			s.downstream,
		)
	}()

	go func() {
		defer s.workers.Done()

		s.upstreamReader.Run(
			s.upstream,
		)
	}()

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

func (s *session) Close() error {
	s.closeOnce.Do(func() {
		s.closeErr = errors.Join(
			closeConnection(s.downstream),
			closeConnection(s.upstream),
		)
	})

	return s.closeErr
}

func (s *session) Run(
	ctx context.Context,
) error {
	sessionCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	s.startWorkers(
		sessionCtx,
		cancel,
	)

	<-sessionCtx.Done()

	cause := context.Cause(sessionCtx)

	s.termination = classifyTermination(cause)

	closeErr := s.Close()

	s.workers.Wait()

	return errors.Join(
		cause,
		closeErr,
	)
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
}
