package engine

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
)

type Engine struct {
	source   Source
	pipeline *Pipeline
	sink     Sink
}

func New(
	source Source,
	pipeline *Pipeline,
	sink Sink,
) *Engine {
	return &Engine{
		source:   source,
		pipeline: pipeline,
		sink:     sink,
	}
}

func (e *Engine) Run(
	ctx context.Context,
) (stats Stats, err error) {
	return e.RunWithLimits(ctx, EventLimits{})
}

func (e *Engine) RunWithLimits(
	ctx context.Context,
	limits EventLimits,
) (stats Stats, err error) {
	started := time.Now()
	reason := SourceExhausted

	defer func() {
		if err == errPublishedLimit {
			err = nil
			reason = MaxPublishedEvents
		}
		if err == nil {
			stats.TerminationReason = reason
		}
		stats.Duration = time.Since(started)
		stats.Transformers = e.pipeline.Stats()
	}()

	emit := func(ev event.Event) error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		if err := e.sink.Publish(ctx, ev); err != nil {
			return fmt.Errorf("publish event: %w", err)
		}

		stats.PublishedEvents++

		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if stats.PublishedEvents == limits.MaxPublishedEvents {
			return errPublishedLimit
		}
		return nil
	}

	for {
		if ctx.Err() != nil {
			return stats, context.Cause(ctx)
		}

		ev, err := e.source.Next(ctx)

		if err == io.EOF {
			break
		}

		if err != nil {
			return stats, fmt.Errorf("read event: %w", err)
		}

		stats.InputEvents++

		if err := e.pipeline.Process(
			ctx, ev, emit,
		); err != nil {
			return stats, err
		}

		if stats.InputEvents == limits.MaxInputEvents {
			reason = MaxInputEvents
			break
		}
	}

	if err := e.pipeline.Flush(ctx, emit); err != nil {
		return stats, err
	}

	return stats, nil
}
