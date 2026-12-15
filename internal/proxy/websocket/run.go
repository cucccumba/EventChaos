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

	phase := PhaseStartup

	serverStarted := false

	var watcherDone chan struct{}

	defer func() {
		// Capture the primary termination before
		// cleanup changes the execution context.
		if !stats.SessionStarted && err != nil {
			stats.Termination =
				classifyPreSessionTermination(
					phase,
					err,
					runCtx.Err() != nil,
				)
		}

		cancel(nil)

		if watcherDone != nil {
			<-watcherDone
		}

		err = errors.Join(
			err,
			p.Close(),
		)

		if serverStarted {
			<-p.serverDone
		}

		stats.Duration = time.Since(started)
	}()

	defer func() {
		if !stats.SessionStarted && err != nil {
			stats.Termination =
				classifyPreSessionTermination(
					phase,
					err,
					runCtx.Err() != nil,
				)
		}
	}()

	if runCtx.Err() != nil {
		return stats, context.Cause(runCtx)
	}

	go p.serve()

	serverStarted = true

	watcherDone = make(chan struct{})

	go func() {
		defer close(watcherDone)

		p.watchServer(
			runCtx,
			cancel,
		)
	}()

	phase = PhaseAccept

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

	phase = PhaseUpstreamConnect

	upstream, err := p.connectUpstream(runCtx)
	if err != nil {
		if runCtx.Err() != nil {
			return stats, context.Cause(runCtx)
		}

		return stats, err
	}

	phase = PhaseSession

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
	stats.Termination.Phase = PhaseSession

	return stats, sessionErr
}
