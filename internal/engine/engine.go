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

	if err := e.pipeline.initSchedules(started); err != nil {
		return stats, fmt.Errorf(
			"initialize schedules: %w",
			err,
		)
	}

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

	var timer flushTimer
	var reader *sourceReader

	defer func() {
		timer.Stop()

		if reader != nil {
			if result, ok := reader.stop(); ok {
				stats.discardReadResult(result)
			}
		}
	}()

	source, ok := e.source.(InterruptibleSource)
	interruptible := ok && source.SupportsInterruptibleRead()

	admission, hasAdmission := e.source.(AdmissionSource)

	for {
		if ctx.Err() != nil {
			return stats, context.Cause(ctx)
		}

		if err := e.flushReady(ctx, emit); err != nil {
			return stats, err
		}

		if reader == nil && interruptible {
			if _, active := e.pipeline.NextFlushAt(); active {
				reader = newSourceReader(ctx, e.source)
			}
		}

		var result readResult

		if reader != nil {
			var waitErr error

			result, waitErr = e.waitForRead(
				ctx, reader, &timer, emit,
			)

			if waitErr != nil {
				return stats, waitErr
			}
		} else {
			result.event, result.err = e.source.Next(ctx)
		}

		if ctx.Err() != nil {
			stats.discardReadResult(result)
			return stats, context.Cause(ctx)
		}

		if result.err == io.EOF {
			break
		}

		if result.err != nil {
			return stats, fmt.Errorf("read event: %w", result.err)
		}

		if err := e.flushReady(ctx, emit); err != nil {
			stats.discardReadResult(result)
			return stats, err
		}

		if ctx.Err() != nil {
			stats.discardReadResult(result)
			return stats, context.Cause(ctx)
		}

		if hasAdmission && !admission.TryAdmit() {
			stats.discardReadResult(result)
			break
		}

		stats.InputEvents++

		if err := e.pipeline.Process(
			ctx, result.event, emit,
		); err != nil {
			return stats, err
		}

		if stats.InputEvents == limits.MaxInputEvents {
			reason = MaxInputEvents
			break
		}
	}

	timer.Stop()

	if err := e.pipeline.Flush(ctx, emit); err != nil {
		return stats, err
	}

	return stats, nil
}

func (e *Engine) waitForRead(
	ctx context.Context,
	reader *sourceReader,
	timer *flushTimer,
	emit func(event.Event) error,
) (readResult, error) {
	select {
	case <-ctx.Done():
		return readResult{}, context.Cause(ctx)

	case reader.requests <- struct{}{}:
	}

	for {
		if ctx.Err() != nil {
			return readResult{}, context.Cause(ctx)
		}

		timer.Update(e.pipeline.NextFlushAt())

		select {
		case <-ctx.Done():
			return readResult{}, context.Cause(ctx)

		case result := <-reader.results:
			return result, nil

		case <-timer.C():
			timer.Stop()

			if err := e.pipeline.FlushDue(
				ctx, time.Now(), emit,
			); err != nil {
				return readResult{}, err
			}
		}
	}
}

func (e *Engine) flushReady(
	ctx context.Context,
	emit func(event.Event) error,
) error {
	now := time.Now()
	deadline, active := e.pipeline.NextFlushAt()

	if !active || now.Before(deadline) {
		return nil
	}

	return e.pipeline.FlushDue(ctx, now, emit)
}
