package engine

import (
	"context"
	"fmt"
	"slices"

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
	if err := ctx.Err(); err != nil {
		return err
	}

	if index == len(p.transformers) {
		return emit(e)
	}

	events, err := p.transformers[index].Apply(ctx, e)
	p.stats[index].InputEvents++
	p.stats[index].OutputEvents += uint64(len(events))
	if err != nil {
		return fmt.Errorf("transformer %d: %w", index, err)
	}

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
		if err := ctx.Err(); err != nil {
			return err
		}

		events, err := transformer.Flush(ctx)
		p.stats[index].OutputEvents += uint64(len(events))
		if err != nil {
			return fmt.Errorf(
				"flush transformer %d: %w", index, err,
			)
		}

		for _, e := range events {
			if err := p.processFrom(
				ctx, index+1, e, emit,
			); err != nil {
				return err
			}
		}
	}

	return nil
}

func (p *Pipeline) Stats() []TransformerStats {
	result := slices.Clone(p.stats)

	for i := range result {
		input := result[i].InputEvents
		output := result[i].OutputEvents

		if output > input {
			result[i].AddedEvents = output - input
		}

		if input > output {
			result[i].RemovedEvents = input - output
		}
	}

	return result
}
