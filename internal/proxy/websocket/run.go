package websocket

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func (p *Proxy) Run(
	ctx context.Context,
) (stats ProxyStats, err error) {
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	if err := p.markStarted(cancel); err != nil {
		return stats, err
	}

	started := time.Now()

	stats.Seed = p.options.Seed

	stats.DownstreamToUpstream.Seed =
		deriveDirectionalSeed(
			p.options.Seed,
			DownstreamToUpstream,
		)

	stats.UpstreamToDownstream.Seed =
		deriveDirectionalSeed(
			p.options.Seed,
			UpstreamToDownstream,
		)

	defer func() {
		stats.Duration = time.Since(started)
	}()

	defer func() {
		err = errors.Join(err, p.Close())
	}()

	if runCtx.Err() != nil {
		return stats, context.Cause(runCtx)
	}

	go p.serve()

	defer func() {
		_ = p.Close()
		<-p.serverDone
	}()

	watcherDone := make(chan struct{})

	go func() {
		defer close(watcherDone)

		p.watchServer(
			runCtx,
			cancel,
		)
	}()

	defer func() {
		cancel(nil)
		<-watcherDone
	}()

	downstream, err := p.waitForClient(runCtx)
	if err != nil {
		if runCtx.Err() != nil {
			return stats, context.Cause(runCtx)
		}

		return stats, fmt.Errorf(
			"wait for downstream client: %w",
			err,
		)
	}

	upstream, err := p.connectUpstream(runCtx)
	if err != nil {
		if runCtx.Err() != nil {
			return stats, context.Cause(runCtx)
		}

		return stats, err
	}

	s, err := p.createSession(
		runCtx,
		downstream,
		upstream,
	)
	if err != nil {
		if runCtx.Err() != nil {
			return stats, context.Cause(runCtx)
		}

		return stats, err
	}

	stats.SessionStarted = true

	sessionStarted := time.Now()

	sessionErr := s.Run(
		runCtx,
		cancel,
	)

	stats.SessionDuration =
		time.Since(sessionStarted)

	s.collectStats(&stats)

	stats.Termination = s.termination

	return stats, sessionErr
}
