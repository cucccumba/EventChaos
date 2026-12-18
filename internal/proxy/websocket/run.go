package websocket

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/cucccumba/eventchaos/internal/proxy/websocket/session"
)

func (p *Proxy) Run(
	ctx context.Context,
	maxInputEvents uint64,
	maxPublishedEvents uint64,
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
	var downstream *acceptedDownstream

	defer func() {
		cancel(nil)

		if watcherDone != nil {
			<-watcherDone
		}

		err = errors.Join(
			err,
			p.Close(),
		)

		p.options.Upstream.Headers = nil
		p.options.Upstream.URL = ""

		if downstream != nil && !stats.SessionStarted {
			discarded := downstream.reader.DiscardBuffered()
			stats.DownstreamToUpstream.DiscardedReadEvents = discarded.Events
			stats.DownstreamToUpstream.DiscardedReadBytes = discarded.Bytes
		}

		if serverStarted {
			<-p.serverDone
		}

		stats.Duration = time.Since(started)
	}()

	defer func() {
		if !stats.SessionStarted && stats.Termination.Reason == "" && err != nil {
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

	downstream, err = p.waitForClient(runCtx)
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

	dialCtx, stopDial := context.WithCancelCause(runCtx)
	stopOnDisconnect := context.AfterFunc(downstream.finished, func() {
		stopDial(context.Cause(downstream.finished))
	})
	upstream, err := p.connectUpstream(
		dialCtx,
		downstream.forwardedHeaders,
		downstream.conn.Subprotocol(),
	)

	downstream.forwardedHeaders = nil
	stopOnDisconnect()
	stopDial(nil)
	if runCtx.Err() == nil && downstream.finished.Err() != nil {
		readErr := &DirectionError{
			Direction: DownstreamToUpstream,
			Err:       &OperationError{Operation: OperationRead, Err: context.Cause(downstream.finished)},
		}
		stats.Termination = session.ClassifyTermination(readErr)
		stats.Termination.Phase = phase
		if stats.Termination.IsNormal() {
			return stats, nil
		}
		return stats, readErr
	}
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
		maxInputEvents,
		maxPublishedEvents,
	)
	if err != nil {
		if runCtx.Err() != nil {
			return stats, context.Cause(runCtx)
		}

		return stats, err
	}

	stats.SessionStarted = true

	sessionStarted := time.Now()

	sessionErr := s.Run(runCtx)

	stats.SessionDuration =
		time.Since(sessionStarted)

	result := s.Result()
	stats.DownstreamToUpstream.setResult(result.DownstreamToUpstream)
	stats.UpstreamToDownstream.setResult(result.UpstreamToDownstream)

	stats.Termination = result.Termination

	return stats, sessionErr
}
