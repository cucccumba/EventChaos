package runner

import (
	"context"

	"github.com/cucccumba/eventchaos/internal/engine"
)

type clientWaiter interface {
	WaitForClient(ctx context.Context) error
}

type clientErrorReporter interface {
	ClientErrors() <-chan error
}

func waitForSink(
	ctx context.Context,
	sink engine.Sink,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if waiter, ok := sink.(clientWaiter); ok {
		return waiter.WaitForClient(ctx)
	}

	return nil
}
