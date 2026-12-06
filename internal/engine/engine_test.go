package engine

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
)

type engineTestSource struct {
	ids   []string
	end   error
	reads int
}

func (s *engineTestSource) Next(context.Context) (event.Event, error) {
	s.reads++
	if s.reads > len(s.ids) {
		return event.Event{}, s.end
	}
	return event.Event{ID: s.ids[s.reads-1]}, nil
}

type engineTestSink func(event.Event) error

func (s engineTestSink) Publish(_ context.Context, e event.Event) error {
	return s(e)
}

func TestEngineCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	source := &engineTestSource{ids: []string{"first", "second"}, end: io.EOF}
	sink := engineTestSink(func(event.Event) error {
		cancel()
		return nil
	})

	stats, err := New(source, NewPipeline(), sink).Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
	if source.reads != 1 || stats.InputEvents != 1 || stats.PublishedEvents != 1 {
		t.Errorf("after cancellation got %d reads and stats %+v, want one event read and published", source.reads, stats)
	}
}

func TestEngineFailures(t *testing.T) {
	failure := errors.New("test failure")
	for _, tc := range []struct {
		name          string
		sourceEnd     error
		sinkErr       error
		wantPublished uint64
		wantReads     int
	}{
		{"source", failure, nil, 1, 2},
		{"sink", io.EOF, failure, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &engineTestSource{ids: []string{"first"}, end: tc.sourceEnd}
			calls := 0
			sink := engineTestSink(func(event.Event) error {
				calls++
				return tc.sinkErr
			})
			stats, err := New(source, NewPipeline(), sink).Run(t.Context())
			if !errors.Is(err, failure) {
				t.Fatalf("Run returned %v, want %v", err, failure)
			}
			if source.reads != tc.wantReads || calls != 1 {
				t.Errorf("got %d reads and %d publish calls, want %d and 1", source.reads, calls, tc.wantReads)
			}
			if stats.InputEvents != 1 || stats.PublishedEvents != tc.wantPublished {
				t.Errorf("got stats %+v, want 1 input and %d published", stats, tc.wantPublished)
			}
		})
	}
}

func TestEngineStatistics(t *testing.T) {
	var counters metrics.TransformerMetrics
	source := &engineTestSource{ids: []string{"first", "second"}, end: io.EOF}
	pipeline := NewPipeline(pipelineTestStage{
		name:     "append",
		counters: &counters,
		apply:    func(e event.Event) ([]event.Event, error) { return []event.Event{e}, nil },
		flush: func() ([]event.Event, error) {
			counters.AddedEvents++
			return []event.Event{{ID: "last"}}, nil
		},
	})
	var published []string
	var elapsed time.Duration
	var started time.Time
	sink := engineTestSink(func(e event.Event) error {
		published = append(published, e.ID)
		if len(published) == 1 {
			started = time.Now()
		}
		elapsed = time.Since(started)
		return nil
	})
	before := time.Now()
	stats, err := New(source, pipeline, sink).Run(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Duration < elapsed || stats.Duration > time.Since(before) {
		t.Errorf("duration %v outside observed run bounds", stats.Duration)
	}
	if want := []string{"first", "second", "last"}; !slices.Equal(published, want) {
		t.Errorf("published %v, want %v", published, want)
	}
	if stats.InputEvents != 2 || stats.PublishedEvents != 3 {
		t.Errorf("got stats %+v, want 2 input and 3 published", stats)
	}
	want := []TransformerStats{{Name: "append", InputEvents: 2, OutputEvents: 3, TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 1}}}
	if !slices.Equal(stats.Transformers, want) {
		t.Errorf("transformer stats %+v, want %+v", stats.Transformers, want)
	}
}
