package websocket

import (
	"context"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/proxy/websocket/session"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func (p *Proxy) createSession(
	ctx context.Context,
	downstream *acceptedDownstream,
	upstream *ws.Conn,
	maxInputEvents uint64,
	maxPublishedEvents uint64,
) (*session.Session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, ErrProxyClosed
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	drainTimeout := p.options.DrainTimeout
	if drainTimeout == 0 {
		drainTimeout = transport.DefaultProxyDrainTimeout
	}
	s := session.New(
		session.Peer{
			Conn:         downstream.conn,
			Reader:       downstream.reader,
			WriteTimeout: p.options.Downstream.WriteTimeout,
		},
		session.Peer{
			Conn:         upstream,
			Reader:       transport.NewReader(p.options.Upstream.ReadBuffer),
			WriteTimeout: p.options.Upstream.WriteTimeout,
		},
		downstream.finished,
		drainTimeout,
		p.downstreamToUpstreamPipeline,
		p.upstreamToDownstreamPipeline,
		maxInputEvents,
		maxPublishedEvents,
	)
	p.session = s

	p.downstream = nil
	p.upstream = nil

	p.downstreamToUpstreamPipeline = nil
	p.upstreamToDownstreamPipeline = nil

	return s, nil
}
