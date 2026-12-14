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

	_, err = p.waitForClient(runCtx)
	if err != nil {
		if runCtx.Err() != nil {
			return context.Cause(runCtx)
		}

		return fmt.Errorf(
			"wait for downstream client: %w",
			err,
		)
	}

	_, err = p.connectUpstream(runCtx)
	if err != nil {
		if runCtx.Err() != nil {
			return context.Cause(runCtx)
		}

		return err
	}

	// Temporary
	select {
	case <-runCtx.Done():
		return context.Cause(runCtx)

	case <-p.serverDone:
		p.mu.Lock()
		defer p.mu.Unlock()

		if p.serverErr != nil {
			return p.serverErr
		}

		return ErrProxyClosed
	}
}
