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

type scheduleDecision struct {
	allowed    bool
	expiredNow bool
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
		stats[i].Scheduled = step.Schedule != nil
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

	decision := scheduleDecision{allowed: true}

	if step.Schedule != nil {
		var err error

		decision, err = p.evaluateSchedule(index, time.Now())
		if err != nil {
			return err
		}

		if decision.allowed {
			stats.ScheduleAllowedEvents++
		} else {
			stats.ScheduleSkippedEvents++
		}
	}

	apply := decision.allowed

	if apply && step.Matcher != nil {
		if step.Matcher.Match(e) {
			stats.MatchedEvents++
		} else {
			stats.SkippedEvents++
			apply = false
		}
	}

	if apply {
		if err := p.applyStep(ctx, index, e, emit); err != nil {
			return err
		}
	}

	if decision.expiredNow {
		if err := p.flushStep(ctx, index, emit); err != nil {
			return err
		}
	}

	if !apply {
		return p.processFrom(ctx, index+1, e, emit)
	}

	return nil
}

func (p *Pipeline) applyStep(
	ctx context.Context,
	index int,
	e event.Event,
	emit func(event.Event) error,
) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	transformer := p.steps[index].Transformer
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
	for index := range p.steps {
		if err := p.flushStep(
			ctx, index, emit,
		); err != nil {
			return err
		}
	}

	return nil
}

func (p *Pipeline) flushStep(
	ctx context.Context,
	index int,
	emit func(event.Event) error,
) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	step := p.steps[index]
	stats := &p.stats[index]

	events, err := step.Transformer.Flush(ctx)
	if err != nil {
		stats.FlushErrors++

		return fmt.Errorf(
			"flush transformer %d (%s): %w",
			index,
			step.Transformer.Name(),
			err,
		)
	}

	stats.OutputEvents += uint64(len(events))

	for _, e := range events {
		if err := p.processFrom(
			ctx, index+1, e, emit,
		); err != nil {
			return err
		}
	}

	return nil
}

func (p *Pipeline) NextFlushAt() (time.Time, bool) {
	var earliest time.Time
	found := false

	consider := func(deadline time.Time, ok bool) {
		if !ok {
			return
		}

		if !found || deadline.Before(earliest) {
			earliest = deadline
			found = true
		}
	}

	for index, step := range p.steps {
		if timed, ok := step.Transformer.(TimedTransformer); ok {
			consider(timed.NextFlushAt())
		}

		if p.schedules != nil {
			if s := p.schedules[index]; s != nil {
				consider(s.ExpiresAt())
			}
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

		if p.advanceSchedule(index, now) {
			if err := p.flushStep(ctx, index, emit); err != nil {
				return err
			}

			continue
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
	now := time.Now()

	for i, step := range p.steps {
		result[i].TransformerMetrics =
			step.Transformer.Metrics()

		if p.schedules != nil {
			if s := p.schedules[i]; s != nil {
				snapshot := *s
				snapshot.Advance(now)
				result[i].ScheduleState = snapshot.State().String()
			}
		}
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

func (p *Pipeline) evaluateSchedule(
	index int,
	now time.Time,
) (scheduleDecision, error) {
	if p.schedules == nil {
		return scheduleDecision{}, fmt.Errorf(
			"step %d: schedules are not initialized",
			index,
		)
	}

	s := p.schedules[index]

	previous := s.State()
	allowed := s.AllowEvent(now)

	return scheduleDecision{
		allowed: allowed,
		expiredNow: previous != schedule.Expired &&
			s.State() == schedule.Expired,
	}, nil
}

func (p *Pipeline) advanceSchedule(
	index int,
	now time.Time,
) bool {
	if p.schedules == nil {
		return false
	}

	s := p.schedules[index]
	if s == nil {
		return false
	}

	previous := s.State()

	s.Advance(now)

	return previous != schedule.Expired &&
		s.State() == schedule.Expired
}
