package engine

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/cucccumba/eventchaos/internal/event"
)

type pipelineTestStage struct {
	name  string
	apply func(event.Event) ([]event.Event, error)
	flush func() ([]event.Event, error)
}

func (s pipelineTestStage) Name() string { return s.name }

func (s pipelineTestStage) Apply(_ context.Context, e event.Event) ([]event.Event, error) {
	return s.apply(e)
}

func (s pipelineTestStage) Flush(context.Context) ([]event.Event, error) {
	if s.flush == nil {
		return nil, nil
	}
	return s.flush()
}

func TestEmptyPipeline(t *testing.T) {
	p := NewPipeline()
	input := event.Event{ID: "input", Payload: []byte("data")}
	calls := 0
	emit := func(got event.Event) error {
		calls++
		if !got.Equal(input) {
			t.Errorf("emitted %+v, want %+v", got, input)
		}
		return nil
	}
	if err := p.Process(t.Context(), input, emit); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(t.Context(), emit); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || len(p.Stats()) != 0 {
		t.Fatalf("got %d emissions and stats %+v", calls, p.Stats())
	}
}

func TestPipelineProcessAndStats(t *testing.T) {
	p := NewPipeline(
		pipelineTestStage{name: "expand", apply: func(e event.Event) ([]event.Event, error) {
			return []event.Event{e, {ID: "skip"}, {ID: e.ID + "-copy"}}, nil
		}},
		pipelineTestStage{name: "filter", apply: func(e event.Event) ([]event.Event, error) {
			if e.ID == "skip" {
				return nil, nil
			}
			return []event.Event{e}, nil
		}},
	)
	var ids []string
	for _, id := range []string{"a", "b"} {
		err := p.Process(t.Context(), event.Event{ID: id}, func(e event.Event) error {
			ids = append(ids, e.ID)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"a", "a-copy", "b", "b-copy"}; !slices.Equal(ids, want) {
		t.Errorf("emitted %v, want %v", ids, want)
	}
	want := []TransformerStats{
		{Name: "expand", InputEvents: 2, OutputEvents: 6, AddedEvents: 4},
		{Name: "filter", InputEvents: 6, OutputEvents: 4, RemovedEvents: 2},
	}
	stats := p.Stats()
	if !slices.Equal(stats, want) {
		t.Fatalf("stats %+v, want %+v", stats, want)
	}
	stats[0].Name = "changed"
	if got := p.Stats(); !slices.Equal(got, want) {
		t.Errorf("editing stats changed pipeline stats to %+v", got)
	}
}

func TestPipelineFlushThroughDownstreamStages(t *testing.T) {
	var buffered []event.Event
	p := NewPipeline(
		pipelineTestStage{name: "source", flush: func() ([]event.Event, error) {
			return []event.Event{{ID: "a"}, {ID: "b"}}, nil
		}},
		pipelineTestStage{name: "buffer", apply: func(e event.Event) ([]event.Event, error) {
			e.ID += "-buffered"
			buffered = append(buffered, e)
			return nil, nil
		}, flush: func() ([]event.Event, error) {
			return buffered, nil
		}},
	)
	var ids []string
	if err := p.Flush(t.Context(), func(e event.Event) error {
		ids = append(ids, e.ID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"a-buffered", "b-buffered"}; !slices.Equal(ids, want) {
		t.Errorf("emitted %v, want %v", ids, want)
	}
	want := []TransformerStats{
		{Name: "source", OutputEvents: 2, AddedEvents: 2},
		{Name: "buffer", InputEvents: 2, OutputEvents: 2},
	}
	if got := p.Stats(); !slices.Equal(got, want) {
		t.Errorf("stats %+v, want %+v", got, want)
	}
}

func TestPipelineErrors(t *testing.T) {
	failure := errors.New("failed")
	for _, operation := range []string{"process", "flush"} {
		for _, cause := range []string{"transformer", "emit", "cancellation"} {
			t.Run(operation+"/"+cause, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				wantErr := failure
				if cause == "cancellation" {
					cancel()
					wantErr = context.Canceled
				}
				run := func() ([]event.Event, error) {
					if cause == "cancellation" {
						t.Fatal("transformer ran after cancellation")
					}
					if cause == "transformer" {
						return nil, failure
					}
					return []event.Event{{ID: "first"}, {ID: "second"}}, nil
				}
				p := NewPipeline(pipelineTestStage{
					apply: func(event.Event) ([]event.Event, error) { return run() },
					flush: run,
				})
				calls := 0
				emit := func(event.Event) error {
					calls++
					return failure
				}
				var err error
				if operation == "process" {
					err = p.Process(ctx, event.Event{}, emit)
				} else {
					err = p.Flush(ctx, emit)
				}
				if !errors.Is(err, wantErr) {
					t.Errorf("got error %v, want %v", err, wantErr)
				}
				wantCalls := 0
				if cause == "emit" {
					wantCalls = 1
				}
				if calls != wantCalls {
					t.Errorf("emit called %d times, want %d", calls, wantCalls)
				}
			})
		}
	}
}
