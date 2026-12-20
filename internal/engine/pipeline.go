package engine

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
)

type Pipeline struct {
	transformers []Transformer
	stats        []TransformerStats
}

func NewPipeline(transformers ...Transformer) *Pipeline {
	stats := make([]TransformerStats, len(transformers))

	for i, transformer := range transformers {
		stats[i].Name = transformer.Name()
	}

	return &Pipeline{
		transformers: slices.Clone(transformers),
		stats:        stats,
	}
}

func (p *Pipeline) Process(
	ctx context.Context,
	e event.Event,
	emit func(event.Event) error,
) error {
	return p.processFrom(ctx, 0, e, emit)
}

func (p *Pipeline) processFrom(
	ctx context.Context,
	index int,
	e event.Event,
	emit func(event.Event) error,
) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	if index == len(p.transformers) {
		return emit(e)
	}

	transformer := p.transformers[index]
	stats := &p.stats[index]

	stats.InputEvents++

	events, err := transformer.Apply(ctx, e)
	if err != nil {
		stats.ApplyErrors++

		return fmt.Errorf(
			"transformer %d (%s): %w",
			index,
			transformer.Name(),
			err,
		)
	}

	stats.OutputEvents += uint64(len(events))

	for _, next := range events {
		if err := p.processFrom(
			ctx, index+1, next, emit,
		); err != nil {
			return err
		}
	}

	return nil
}

func (p *Pipeline) Flush(
	ctx context.Context,
	emit func(event.Event) error,
) error {
	for index, transformer := range p.transformers {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		events, err := transformer.Flush(ctx)

		if err != nil {
			p.stats[index].FlushErrors++

			return fmt.Errorf(
				"flush transformer %d (%s): %w",
				index,
				transformer.Name(),
				err,
			)
		}

		p.stats[index].OutputEvents += uint64(len(events))
		for _, e := range events {
			if err := p.processFrom(ctx, index+1, e, emit); err != nil {
				return err
			}
		}
	}

	return nil
}

func (p *Pipeline) NextFlushAt() (time.Time, bool) {
	var earliest time.Time
	found := false

	for _, transformer := range p.transformers {
		timed, ok := transformer.(TimedTransformer)
		if !ok {
			continue
		}

		deadline, ok := timed.NextFlushAt()
		if !ok {
			continue
		}

		if !found || deadline.Before(earliest) {
			earliest = deadline
			found = true
		}
	}

	return earliest, found
}

func (p *Pipeline) FlushDue(
	ctx context.Context,
	now time.Time,
	emit func(event.Event) error,
) error {
	for index, transformer := range p.transformers {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		timed, ok := transformer.(TimedTransformer)
		if !ok {
			continue
		}

		deadline, ok := timed.NextFlushAt()
		if !ok || now.Before(deadline) {
			continue
		}

		events, err := timed.FlushDue(ctx, now)
		if err != nil {
			p.stats[index].FlushErrors++

			return fmt.Errorf(
				"timed flush transformer %d (%s): %w",
				index,
				transformer.Name(),
				err,
			)
		}

		p.stats[index].OutputEvents += uint64(len(events))

		for _, e := range events {
			if err := p.processFrom(ctx, index+1, e, emit); err != nil {
				return err
			}
		}
	}

	return nil
}

func (p *Pipeline) Stats() []TransformerStats {
	result := slices.Clone(p.stats)

	for i, transformer := range p.transformers {
		result[i].TransformerMetrics =
			transformer.Metrics()
	}

	return result
}
