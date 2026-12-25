package engine

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/matcher"
	"github.com/cucccumba/eventchaos/internal/schedule"
)

type Pipeline struct {
	steps     []PipelineStep
	stats     []TransformerStats
	schedules []*schedule.Schedule
}

type PipelineStep struct {
	Transformer Transformer
	Matcher     matcher.EventMatcher
	Schedule    *schedule.Config
}

func NewPipeline(transformers ...Transformer) *Pipeline {
	stats := make([]TransformerStats, len(transformers))
	steps := make([]PipelineStep, len(transformers))

	for i, transformer := range transformers {
		steps[i].Transformer = transformer
		stats[i].Name = transformer.Name()
	}

	return &Pipeline{
		steps: steps,
		stats: stats,
	}
}

func NewPipelineWithSteps(
	steps ...PipelineStep,
) (*Pipeline, error) {
	stats := make([]TransformerStats, len(steps))

	steps = slices.Clone(steps)

	for i, step := range steps {
		if step.Transformer == nil {
			return nil, fmt.Errorf("step %d: transformer must not be nil", i)
		}

		if step.Matcher != nil {
			if err := step.Matcher.Validate(); err != nil {
				return nil, fmt.Errorf("step %d: %w", i, err)
			}
		}

		if step.Schedule != nil {
			if err := step.Schedule.Validate(); err != nil {
				return nil, fmt.Errorf(
					"step %d: schedule: %w",
					i,
					err,
				)
			}
			cfg := *step.Schedule
			steps[i].Schedule = &cfg
		}

		stats[i].Name = step.Transformer.Name()
		stats[i].Conditional = step.Matcher != nil
	}

	return &Pipeline{
		steps: steps,
		stats: stats,
	}, nil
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

	if index == len(p.steps) {
		return emit(e)
	}

	step := p.steps[index]
	stats := &p.stats[index]

	if step.Schedule != nil {
		allowed, err := p.allowScheduledEvent(index, time.Now())
		if err != nil {
			return err
		}

		if !allowed {
			return p.processFrom(
				ctx, index+1, e, emit,
			)
		}
	}

	if step.Matcher != nil {
		if !step.Matcher.Match(e) {
			stats.SkippedEvents++

			return p.processFrom(
				ctx, index+1, e, emit,
			)
		}

		stats.MatchedEvents++
	}

	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	transformer := step.Transformer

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
	for index, step := range p.steps {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		events, err := step.Transformer.Flush(ctx)

		if err != nil {
			p.stats[index].FlushErrors++

			return fmt.Errorf(
				"flush transformer %d (%s): %w",
				index,
				step.Transformer.Name(),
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

	for _, step := range p.steps {
		timed, ok := step.Transformer.(TimedTransformer)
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
	for index, step := range p.steps {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		timed, ok := step.Transformer.(TimedTransformer)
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
				step.Transformer.Name(),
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

	for i, step := range p.steps {
		result[i].TransformerMetrics =
			step.Transformer.Metrics()
	}

	return result
}

func (p *Pipeline) initSchedules(startedAt time.Time) error {
	schedules := make([]*schedule.Schedule, len(p.steps))

	for i, step := range p.steps {
		if step.Schedule == nil {
			continue
		}

		s, err := schedule.New(*step.Schedule, startedAt)
		if err != nil {
			return fmt.Errorf(
				"step %d: schedule: %w",
				i,
				err,
			)
		}

		schedules[i] = s
	}

	p.schedules = schedules

	return nil
}

func (p *Pipeline) allowScheduledEvent(
	index int,
	now time.Time,
) (bool, error) {
	if p.schedules == nil {
		return false, fmt.Errorf(
			"step %d: schedules are not initialized",
			index,
		)
	}

	return p.schedules[index].AllowEvent(now), nil
}
