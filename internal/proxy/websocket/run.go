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

	if err := ctx.Err(); err != nil {
		return err
	}

	go p.serve()

	_, err = p.waitForClient(ctx)
	if err != nil {
		return fmt.Errorf(
			"wait for downstream client: %w",
			err,
		)
	}

	// Temporary
	select {
	case <-ctx.Done():
		return ctx.Err()

	case <-p.lifecycleCtx.Done():
		return ErrProxyClosed

	case <-p.serverDone:
		p.mu.Lock()
		defer p.mu.Unlock()

		if p.serverErr != nil {
			return p.serverErr
		}

		return ErrProxyClosed
	}
}
