package websocket

import (
	"context"
	"sync"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func (p *Proxy) runSession(
	ctx context.Context,
	downstream *ws.Conn,
	upstream *ws.Conn,
) error {
	sessionCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	downstreamReader := transport.NewReader(
		p.options.Downstream.ReadBuffer,
	)

	upstreamReader := transport.NewReader(
		p.options.Upstream.ReadBuffer,
	)

	downstreamToUpstream := newDirection(
		DownstreamToUpstream,
		downstreamReader,
		upstream,
		p.options.Upstream.WriteTimeout,
	)

	upstreamToDownstream := newDirection(
		UpstreamToDownstream,
		upstreamReader,
		downstream,
		p.options.Downstream.WriteTimeout,
	)

	var readers sync.WaitGroup

	readers.Add(2)

	go func() {
		defer readers.Done()

		downstreamReader.Run(downstream)
	}()

	go func() {
		defer readers.Done()

		upstreamReader.Run(upstream)
	}()

	var directions sync.WaitGroup

	directions.Add(2)

	go func() {
		defer directions.Done()

		err := downstreamToUpstream.run(sessionCtx)
		cancel(err)
	}()

	go func() {
		defer directions.Done()

		err := upstreamToDownstream.run(sessionCtx)
		cancel(err)
	}()

	<-sessionCtx.Done()

	cause := context.Cause(sessionCtx)

	_ = closeConnection(downstream)
	_ = closeConnection(upstream)

	directions.Wait()
	readers.Wait()

	return cause
}
