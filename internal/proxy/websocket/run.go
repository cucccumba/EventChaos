package websocket

import (
	"context"
	"errors"
	"fmt"
)

func (p *Proxy) Run(
	ctx context.Context,
) (err error) {
	if err := p.markStarted(); err != nil {
		return err
	}

	defer func() {
		err = errors.Join(err, p.Close())
	}()

	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	stop := context.AfterFunc(
		p.lifecycleCtx,
		func() {
			cancel(ErrProxyClosed)
		},
	)
	defer stop()

	if p.lifecycleCtx.Err() != nil {
		cancel(ErrProxyClosed)
	}

	if err := runCtx.Err(); err != nil {
		return context.Cause(runCtx)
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
			return context.Cause(runCtx)
		}

		return fmt.Errorf(
			"wait for downstream client: %w",
			err,
		)
	}

	upstream, err := p.connectUpstream(runCtx)
	if err != nil {
		if runCtx.Err() != nil {
			return context.Cause(runCtx)
		}

		return err
	}

	s, err := p.createSession(
		runCtx,
		downstream,
		upstream,
	)
	if err != nil {
		if runCtx.Err() != nil {
			return context.Cause(runCtx)
		}

		return err
	}

	sessionErr := s.Run(runCtx)

	if p.lifecycleCtx.Err() != nil &&
		ctx.Err() == nil {
		return errors.Join(
			ErrProxyClosed,
			sessionErr,
		)
	}

	return sessionErr
}
