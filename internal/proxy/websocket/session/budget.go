package session

import (
	"context"
	"errors"
	"sync"
)

var errInputLimit = errors.New("input event limit reached")
var errPublishedLimit = errors.New("published event limit reached")

type EventBudget struct {
	mu sync.Mutex

	inputLimited   bool
	inputRemaining uint64

	publishedLimited   bool
	publishedRemaining uint64
	reserved           uint64

	inputCtx  context.Context
	stopInput context.CancelCauseFunc

	publicationChanged chan struct{}
	cancelSession      context.CancelCauseFunc
}

func NewEventBudget(
	maxInputEvents uint64,
	maxPublishedEvents uint64,
) *EventBudget {
	inputCtx, stopInput := context.WithCancelCause(
		context.Background(),
	)

	return &EventBudget{
		inputLimited:       maxInputEvents > 0,
		inputRemaining:     maxInputEvents,
		publishedLimited:   maxPublishedEvents > 0,
		publishedRemaining: maxPublishedEvents,
		inputCtx:           inputCtx,
		stopInput:          stopInput,
		publicationChanged: make(chan struct{}),
	}
}

func (b *EventBudget) TryAdmit() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.inputLimited {
		return true
	}

	if b.inputRemaining == 0 {
		return false
	}

	b.inputRemaining--

	if b.inputRemaining == 0 {
		b.stopInput(errInputLimit)
	}

	return true
}

func (b *EventBudget) ReservePublication(
	ctx context.Context,
) error {
	for {
		b.mu.Lock()

		if ctx.Err() != nil {
			b.mu.Unlock()
			return context.Cause(ctx)
		}

		if !b.publishedLimited {
			b.mu.Unlock()
			return nil
		}

		if b.reserved < b.publishedRemaining {
			b.reserved++
			b.mu.Unlock()
			return nil
		}

		changed := b.publicationChanged
		b.mu.Unlock()

		select {
		case <-ctx.Done():
			return context.Cause(ctx)

		case <-changed:
		}
	}
}

func (b *EventBudget) CommitPublication() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.publishedLimited {
		return
	}

	b.reserved--
	b.publishedRemaining--

	if b.publishedRemaining == 0 {
		b.cancelSession(errPublishedLimit)
	}
}

func (b *EventBudget) ReleasePublication(
	terminalErr error,
) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.publishedLimited {
		return
	}

	b.reserved--

	if terminalErr != nil {
		b.cancelSession(terminalErr)
	}

	close(b.publicationChanged)
	b.publicationChanged = make(chan struct{})
}
