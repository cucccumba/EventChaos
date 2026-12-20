package engine

import (
	"context"

	"github.com/cucccumba/eventchaos/internal/event"
)

type readResult struct {
	event event.Event
	err   error
}

type sourceReader struct {
	requests chan struct{}
	results  chan readResult
	done     chan struct{}
	cancel   context.CancelFunc
}

func newSourceReader(
	ctx context.Context,
	source Source,
) *sourceReader {
	readCtx, cancel := context.WithCancel(ctx)

	r := &sourceReader{
		requests: make(chan struct{}),
		results:  make(chan readResult, 1),
		done:     make(chan struct{}),
		cancel:   cancel,
	}

	go r.run(readCtx, source)

	return r
}

func (r *sourceReader) run(
	ctx context.Context,
	source Source,
) {
	defer close(r.done)

	for {
		select {
		case <-ctx.Done():
			return

		case <-r.requests:
			if ctx.Err() != nil {
				return
			}

			ev, err := source.Next(ctx)

			r.results <- readResult{
				event: ev,
				err:   err,
			}
		}
	}
}

func (r *sourceReader) stop() (readResult, bool) {
	r.cancel()
	<-r.done

	select {
	case result := <-r.results:
		return result, true

	default:
		return readResult{}, false
	}
}
