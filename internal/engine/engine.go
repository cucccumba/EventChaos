package engine

import (
	"context"
	"errors"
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
	started := time.Now()

	defer func() {
		stats.Duration = time.Since(started)
		stats.Transformers = e.pipeline.Stats()
	}()

	emit := func(ev event.Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := e.sink.Publish(ctx, ev); err != nil {
			return fmt.Errorf("publish event: %w", err)
		}

		stats.PublishedEvents++
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return stats, err
		}

		ev, err := e.source.Next(ctx)

		if errors.Is(err, io.EOF) {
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
	}

	if err := e.pipeline.Flush(ctx, emit); err != nil {
		return stats, err
	}

	return stats, nil
}
