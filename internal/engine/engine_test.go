package engine

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/matcher"
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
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

func TestEngineMatchingMetrics(t *testing.T) {
	matchA := matcher.IDMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("a")}}
	for _, tc := range []struct {
		name    string
		matcher matcher.EventMatcher
		ids     []string
		want    TransformerStats
	}{
		{
			name: "MATCH-METRICS-01 unconditional", ids: []string{"a", "b"},
			want: TransformerStats{InputEvents: 2, OutputEvents: 2},
		},
		{
			name: "MATCH-METRICS-02 all", matcher: matchA, ids: []string{"a", "a"},
			want: TransformerStats{Conditional: true, MatchedEvents: 2, InputEvents: 2, OutputEvents: 2},
		},
		{
			name: "MATCH-METRICS-03 none", matcher: matchA, ids: []string{"b", "c"},
			want: TransformerStats{Conditional: true, SkippedEvents: 2},
		},
		{
			name: "MATCH-METRICS-04 partial", matcher: matchA, ids: []string{"a", "b", "a"},
			want: TransformerStats{Conditional: true, MatchedEvents: 2, SkippedEvents: 1, InputEvents: 2, OutputEvents: 2},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stage := pipelineTestStage{name: "pass", apply: func(e event.Event) ([]event.Event, error) {
				return []event.Event{e}, nil
			}}
			p, err := NewPipelineWithSteps(PipelineStep{Transformer: stage, Matcher: tc.matcher})
			if err != nil {
				t.Fatal(err)
			}
			source := &engineTestSource{ids: tc.ids, end: io.EOF}
			var ids []string
			sink := engineTestSink(func(e event.Event) error {
				ids = append(ids, e.ID)
				return nil
			})
			stats, err := New(source, p, sink).Run(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(ids, tc.ids) {
				t.Errorf("published %v, want %v", ids, tc.ids)
			}
			want := tc.want
			want.Name = stage.Name()
			if !slices.Equal(stats.Transformers, []TransformerStats{want}) {
				t.Errorf("transformers %+v, want [%+v]", stats.Transformers, want)
			}
		})
	}
}

// MATCH-METRICS-08
func TestEngineMatchingMetricsOnApplyError(t *testing.T) {
	failure := errors.New("apply failed")
	p, err := NewPipelineWithSteps(PipelineStep{
		Matcher: matcher.IDMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("a")}},
		Transformer: pipelineTestStage{name: "fail", apply: func(event.Event) ([]event.Event, error) {
			return nil, failure
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	source := &engineTestSource{ids: []string{"skip", "a", "unread"}, end: io.EOF}
	sink := engineTestSink(func(event.Event) error { return nil })
	stats, err := New(source, p, sink).Run(t.Context())
	if !errors.Is(err, failure) {
		t.Fatalf("Run returned %v, want %v", err, failure)
	}
	want := TransformerStats{
		Name: "fail", Conditional: true, MatchedEvents: 1, SkippedEvents: 1,
		InputEvents: 1, ApplyErrors: 1,
	}
	if stats.InputEvents != 2 || stats.PublishedEvents != 1 ||
		!slices.Equal(stats.Transformers, []TransformerStats{want}) {
		t.Errorf("partial stats %+v, want two inputs, one published and [%+v]", stats, want)
	}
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

func TestEngineEventLimits(t *testing.T) {
	writeFailure := errors.New("write failed")
	for _, tc := range []struct {
		name                             string
		limits                           EventLimits
		buffer                           bool
		writeErr                         error
		wantReads, wantWrites, wantFlush int
		wantReason                       TerminationReason
	}{
		{"unlimited EOF", EventLimits{}, true, nil, 3, 2, 1, SourceExhausted},
		{"input closes before next read", EventLimits{MaxInputEvents: 2}, true, nil, 2, 2, 1, MaxInputEvents},
		{"output during duplicate", EventLimits{MaxPublishedEvents: 1}, false, nil, 1, 1, 0, MaxPublishedEvents},
		{"output during input flush", EventLimits{2, 1}, true, nil, 2, 1, 1, MaxPublishedEvents},
		{"failed input flush", EventLimits{2, 1}, true, writeFailure, 2, 0, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &engineTestSource{ids: []string{"a", "b"}, end: io.EOF}
			var pending []event.Event
			flushes, writes := 0, 0
			stage := pipelineTestStage{
				apply: func(e event.Event) ([]event.Event, error) {
					if tc.buffer {
						pending = append(pending, e)
						return nil, nil
					}
					return []event.Event{e, e}, nil
				},
				flush: func() ([]event.Event, error) {
					flushes++
					return pending, nil
				},
			}
			sink := engineTestSink(func(event.Event) error {
				if tc.writeErr == nil {
					writes++
				}
				return tc.writeErr
			})
			stats, err := New(source, NewPipeline(stage), sink).RunWithLimits(t.Context(), tc.limits)
			if !errors.Is(err, tc.writeErr) || stats.TerminationReason != tc.wantReason {
				t.Fatalf("reason %q, error %v", stats.TerminationReason, err)
			}
			if source.reads != tc.wantReads || writes != tc.wantWrites || flushes != tc.wantFlush ||
				stats.InputEvents != uint64(min(source.reads, len(source.ids))) || stats.PublishedEvents != uint64(writes) {
				t.Fatalf("reads %d, writes %d, flushes %d, stats %+v", source.reads, writes, flushes, stats)
			}
		})
	}
}

func TestEngineFlushWhileSourceBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(
			t.Context(), time.Second,
		)
		defer cancel()

		release := make(chan struct{})
		reads := 0

		source := interruptibleTestSource{
			next: func(ctx context.Context) (event.Event, error) {
				reads++

				if reads == 1 {
					return event.Event{ID: "first"}, nil
				}

				select {
				case <-release:
					return event.Event{}, io.EOF

				case <-ctx.Done():
					return event.Event{}, context.Cause(ctx)
				}
			},
		}

		tr, err := reorder.NewWithFlushTimeout(
			5, 42, 500*time.Millisecond,
		)
		if err != nil {
			t.Fatal(err)
		}

		started := time.Now()

		var published []event.Event

		sink := engineTestSink(func(e event.Event) error {
			published = append(published, e)

			if elapsed := time.Since(started); elapsed != 500*time.Millisecond {
				t.Errorf("unexpected flush time: %s", elapsed)
			}

			close(release)
			return nil
		})

		stats, err := New(
			source,
			NewPipeline(tr),
			sink,
		).Run(ctx)

		if err != nil {
			t.Fatal(err)
		}

		if len(published) != 1 || published[0].ID != "first" {
			t.Fatalf("unexpected events: %v", published)
		}

		if stats.InputEvents != 1 || stats.PublishedEvents != 1 {
			t.Fatalf("unexpected stats: %+v", stats)
		}

		if reads != 2 {
			t.Fatalf("unexpected number of reads: %d", reads)
		}

		if stats.TerminationReason != SourceExhausted {
			t.Fatalf("unexpected termination: %s",
				stats.TerminationReason)
		}
	})
}

func TestEngineConditionalTimedFlush(t *testing.T) {
	const timeout = time.Second
	for _, tc := range []struct {
		name        string
		input       []string
		limit       uint64
		cancel      bool
		wantReads   int
		wantStopped bool
		wantIDs     []string
		wantTimes   []time.Duration
	}{
		{
			name: "blocked source", input: []string{"a", "skip"},
			wantReads: 3,
			wantIDs:   []string{"skip", "a"}, wantTimes: []time.Duration{0, timeout},
		},
		{
			name: "cancel before flush", input: []string{"a", "skip"}, cancel: true,
			wantReads: 3, wantStopped: true,
			wantIDs: []string{"skip"}, wantTimes: []time.Duration{0},
		},
		{
			name: "limit on bypass", input: []string{"a", "skip"}, limit: 1,
			wantReads: 2,
			wantIDs:   []string{"skip"}, wantTimes: []time.Duration{0},
		},
		{
			name: "limit during flush", input: []string{"a", "skip", "a"}, limit: 2,
			wantReads: 4, wantStopped: true,
			wantIDs: []string{"skip", "a"}, wantTimes: []time.Duration{0, timeout},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, err := NewPipelineWithSteps(PipelineStep{
					Transformer: testReorderWindow(t, 5, timeout),
					Matcher:     matcher.IDMatcher{Matcher: matcher.ExactMatcher{Expected: []byte("a")}},
				})
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.cancel {
					time.AfterFunc(timeout/2, cancel)
				}

				reads := 0
				stopped := false
				source := interruptibleTestSource{next: func(ctx context.Context) (event.Event, error) {
					reads++
					if reads <= len(tc.input) {
						return event.Event{ID: tc.input[reads-1]}, nil
					}
					select {
					case <-ctx.Done():
						stopped = true
						return event.Event{}, context.Cause(ctx)
					case <-time.After(2 * timeout):
						return event.Event{}, io.EOF
					}
				}}
				start := time.Now()
				var ids []string
				var times []time.Duration
				sink := engineTestSink(func(e event.Event) error {
					ids = append(ids, e.ID)
					times = append(times, time.Since(start))
					return nil
				})
				stats, err := New(source, p, sink).RunWithLimits(ctx, EventLimits{MaxPublishedEvents: tc.limit})
				if tc.cancel {
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("RunWithLimits returned %v, want context.Canceled", err)
					}
				} else {
					wantReason := SourceExhausted
					if tc.limit > 0 {
						wantReason = MaxPublishedEvents
					}
					if err != nil || stats.TerminationReason != wantReason {
						t.Fatalf("termination %v, error %v, want %v", stats.TerminationReason, err, wantReason)
					}
				}
				if !slices.Equal(ids, tc.wantIDs) || !slices.Equal(times, tc.wantTimes) {
					t.Fatalf("published %v at %v, want %v at %v", ids, times, tc.wantIDs, tc.wantTimes)
				}
				if reads != tc.wantReads || stopped != tc.wantStopped ||
					stats.InputEvents != uint64(len(tc.input)) || stats.PublishedEvents != uint64(len(tc.wantIDs)) {
					t.Fatalf("reads %d, stopped %t, stats %+v", reads, stopped, stats)
				}
			})
		})
	}
}

func testReorderWindow(t *testing.T, size int, timeout time.Duration) Transformer {
	t.Helper()
	stage, err := reorder.NewWithFlushTimeout(size, 42, timeout)
	if err != nil {
		t.Fatal(err)
	}
	return stage
}

func testWindowSchedule(t *testing.T, arrivals, want []time.Duration, windows ...time.Duration) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		reads := 0
		source := interruptibleTestSource{next: func(ctx context.Context) (event.Event, error) {
			if reads == len(arrivals) {
				select {
				case <-time.After(time.Hour):
					return event.Event{}, io.EOF
				case <-ctx.Done():
					return event.Event{}, ctx.Err()
				}
			}
			time.Sleep(time.Until(start.Add(arrivals[reads])))
			reads++
			return event.Event{}, nil
		}}
		var stages []Transformer
		for _, timeout := range windows {
			stages = append(stages, testReorderWindow(t, 2, timeout))
		}
		var times []time.Duration
		sink := engineTestSink(func(event.Event) error {
			times = append(times, time.Since(start))
			return nil
		})
		stats, err := New(source, NewPipeline(stages...), sink).Run(t.Context())
		if err != nil || !slices.Equal(times, want) || stats.TerminationReason != SourceExhausted {
			t.Fatalf("publication times %v, want %v; stats %+v, error %v", times, want, stats, err)
		}
	})
}

func TestEngineTimedFlushFullWindow(t *testing.T) {
	testWindowSchedule(t, []time.Duration{0, time.Second}, []time.Duration{time.Second, time.Second}, 5*time.Second)
}

func TestEngineTimedFlushRearm(t *testing.T) {
	testWindowSchedule(t, []time.Duration{0, 3 * time.Second}, []time.Duration{time.Second, 4 * time.Second}, time.Second)
}

func TestEngineTimedFlushMultipleDeadlines(t *testing.T) {
	// The first window feeds the second at 1s. A new input at 2s
	// leaves both timers active until the downstream window expires.
	testWindowSchedule(t, []time.Duration{0, 2 * time.Second}, []time.Duration{2500 * time.Millisecond, 4500 * time.Millisecond}, time.Second, 1500*time.Millisecond)
}

func testTimedSourceEnd(t *testing.T, end error, wantPublished uint64) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		input := &engineTestSource{ids: []string{"buffered"}, end: end}
		var ids []string
		sink := engineTestSink(func(e event.Event) error {
			ids = append(ids, e.ID)
			return nil
		})
		stats, err := New(interruptibleTestSource{next: input.Next}, NewPipeline(testReorderWindow(t, 2, time.Hour)), sink).Run(t.Context())
		wantErr := end
		if end == io.EOF {
			wantErr = nil
		}
		if !errors.Is(err, wantErr) || stats.InputEvents != 1 || stats.Duration != 0 || stats.PublishedEvents != wantPublished || uint64(len(ids)) != wantPublished || (len(ids) > 0 && ids[0] != "buffered") {
			t.Fatalf("events %v, stats %+v, error %v", ids, stats, err)
		}
	})
}

func TestEngineTimedFlushEOF(t *testing.T) {
	testTimedSourceEnd(t, io.EOF, 1)
}

func TestEngineTimedFlushSourceError(t *testing.T) {
	testTimedSourceEnd(t, errors.New("source failed"), 0)
}

func TestEngineTimedFlushCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stopped := false
		source := interruptibleTestSource{next: func(ctx context.Context) (event.Event, error) {
			<-ctx.Done()
			stopped = true
			return event.Event{}, ctx.Err()
		}}
		stage := &pipelineTestTimedStage{active: true, deadline: time.Now().Add(time.Hour)}
		stats, err := New(source, NewPipeline(stage), nil).Run(ctx)
		if !errors.Is(err, context.DeadlineExceeded) || !stopped || stats.InputEvents != 0 || stats.DiscardedReadEvents != 0 {
			t.Fatalf("reader stopped %t, stats %+v, error %v", stopped, stats, err)
		}
	})
}

func testTimedFlushFailure(t *testing.T, failSink, returnEvent bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("flush failed")
		stage := &pipelineTestTimedStage{active: true, deadline: time.Now().Add(time.Second)}
		stage.flushDue = func(time.Time) ([]event.Event, error) {
			if failSink {
				return []event.Event{{ID: "due"}}, nil
			}
			return nil, failure
		}
		stopped := false
		source := interruptibleTestSource{next: func(ctx context.Context) (event.Event, error) {
			<-ctx.Done()
			stopped = true
			if returnEvent {
				return event.Event{Payload: []byte("abc")}, nil
			}
			return event.Event{}, ctx.Err()
		}}
		sink := engineTestSink(func(event.Event) error { return failure })
		stats, err := New(source, NewPipeline(stage), sink).Run(t.Context())
		var discarded uint64
		if returnEvent {
			discarded = 1
		}
		if !errors.Is(err, failure) || !stopped || stats.InputEvents != 0 || stats.PublishedEvents != 0 || stats.DiscardedReadEvents != discarded || stats.DiscardedReadBytes != 3*discarded {
			t.Fatalf("reader stopped %t, stats %+v, error %v", stopped, stats, err)
		}
	})
}

func TestEngineTimedFlushTransformerError(t *testing.T) {
	testTimedFlushFailure(t, false, false)
}

func TestEngineTimedFlushSinkError(t *testing.T) {
	testTimedFlushFailure(t, true, false)
}

func TestEngineTimedFlushDiscardedRead(t *testing.T) {
	testTimedFlushFailure(t, true, true)
}

func TestEngineTimedFlushReadCompleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("due flush failed")
		stage := &pipelineTestTimedStage{}
		stage.flushDue = func(time.Time) ([]event.Event, error) { return nil, failure }
		source := interruptibleTestSource{next: func(context.Context) (event.Event, error) {
			stage.active, stage.deadline = true, time.Now()
			return event.Event{Payload: []byte("done")}, nil
		}}
		stats, err := New(source, NewPipeline(stage), nil).Run(t.Context())
		if !errors.Is(err, failure) || stats.DiscardedReadEvents != 1 || stats.DiscardedReadBytes != 4 || stats.InputEvents != 0 {
			t.Fatalf("stats %+v, error %v", stats, err)
		}
	})
}

func TestEngineUntimedSource(t *testing.T) {
	ctx := t.Context()
	input := &engineTestSource{ids: []string{"one"}, end: io.EOF}
	source := interruptibleTestSource{next: func(readCtx context.Context) (event.Event, error) {
		if readCtx != ctx {
			t.Error("untimed read received a different context")
		}
		return input.Next(readCtx)
	}}
	var ids []string
	sink := engineTestSink(func(e event.Event) error { ids = append(ids, e.ID); return nil })
	stats, err := New(source, NewPipeline(), sink).Run(ctx)
	if err != nil || !slices.Equal(ids, []string{"one"}) || stats.InputEvents != 1 || stats.TerminationReason != SourceExhausted {
		t.Fatalf("events %v, stats %+v, error %v", ids, stats, err)
	}
}

func TestEngineTimedFlushMaxPublishedEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reads := 0
		stopped := false

		source := interruptibleTestSource{
			next: func(ctx context.Context) (event.Event, error) {
				reads++

				if reads <= 3 {
					return event.Event{}, nil
				}

				<-ctx.Done()
				stopped = true

				return event.Event{}, context.Cause(ctx)
			},
		}

		tr := testReorderWindow(t, 5, time.Second)

		writes := 0

		sink := engineTestSink(func(event.Event) error {
			writes++
			return nil
		})

		stats, err := New(
			source,
			NewPipeline(tr),
			sink,
		).RunWithLimits(t.Context(), EventLimits{
			MaxPublishedEvents: 2,
		})

		if err != nil {
			t.Fatal(err)
		}

		if stats.TerminationReason != MaxPublishedEvents {
			t.Fatalf("unexpected termination: %s",
				stats.TerminationReason)
		}

		if stats.InputEvents != 3 ||
			stats.PublishedEvents != 2 ||
			writes != 2 ||
			reads != 4 ||
			!stopped {
			t.Fatalf(
				"unexpected stats: %+v, reads=%d, writes=%d, stopped=%t",
				stats, reads, writes, stopped,
			)
		}
	})
}

func TestEngineTimedFlushMaxInputEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := &engineTestSource{ids: []string{"one", "two", "three"}, end: io.EOF}
		var published []string
		sink := engineTestSink(func(e event.Event) error {
			published = append(published, e.ID)
			return nil
		})
		pipeline := NewPipeline(testReorderWindow(t, 5, time.Hour))
		stats, err := New(interruptibleTestSource{next: input.Next}, pipeline, sink).
			RunWithLimits(t.Context(), EventLimits{MaxInputEvents: 2})
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(published)
		if input.reads != 2 || !slices.Equal(published, input.ids[:2]) ||
			stats.InputEvents != 2 || stats.PublishedEvents != 2 ||
			stats.Transformers[0].BufferedEvents != 0 || stats.Duration != 0 ||
			stats.TerminationReason != MaxInputEvents {
			t.Fatalf("reads %d, published %v, stats %+v", input.reads, published, stats)
		}
	})
}

func TestEngineTimedFlushCombinedLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := &engineTestSource{ids: []string{"one", "two", "three", "four"}, end: io.EOF}
		writes := 0
		sink := engineTestSink(func(event.Event) error {
			writes++
			return nil
		})
		pipeline := NewPipeline(testReorderWindow(t, 5, time.Hour))
		stats, err := New(interruptibleTestSource{next: input.Next}, pipeline, sink).
			RunWithLimits(t.Context(), EventLimits{MaxInputEvents: 3, MaxPublishedEvents: 2})
		if err != nil {
			t.Fatal(err)
		}
		if input.reads != 3 || stats.InputEvents != 3 || writes != 2 || stats.PublishedEvents != 2 ||
			stats.Duration != 0 || stats.TerminationReason != MaxPublishedEvents {
			t.Fatalf("reads %d, writes %d, stats %+v", input.reads, writes, stats)
		}
	})
}

func TestEngineTimedFlushMaxDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		durationLimit := errors.New("duration limit reached")
		ctx, cancel := context.WithTimeoutCause(t.Context(), 500*time.Millisecond, durationLimit)
		defer cancel()

		reads := 0
		source := interruptibleTestSource{next: func(ctx context.Context) (event.Event, error) {
			reads++
			if reads == 1 {
				return event.Event{ID: "buffered"}, nil
			}
			<-ctx.Done()
			return event.Event{}, ctx.Err()
		}}
		sink := engineTestSink(func(e event.Event) error {
			t.Errorf("unexpected publication of %q", e.ID)
			return nil
		})
		pipeline := NewPipeline(testReorderWindow(t, 5, 1500*time.Millisecond))
		stats, err := New(source, pipeline, sink).Run(ctx)
		if !errors.Is(err, durationLimit) {
			t.Fatalf("Run returned %v, want %v", err, durationLimit)
		}
		if stats.InputEvents != 1 || stats.PublishedEvents != 0 || stats.Transformers[0].BufferedEvents != 1 ||
			stats.Duration != 500*time.Millisecond {
			t.Fatalf("unexpected stats %+v", stats)
		}
	})
}

type engineAdmissionTestSource struct {
	Source
	accepted int
	calls    int
}

func (s *engineAdmissionTestSource) TryAdmit() bool {
	s.calls++
	return s.calls <= s.accepted
}

func TestEngineAdmissionAccepted(t *testing.T) {
	input := &engineTestSource{ids: []string{"accepted"}, end: io.EOF}
	source := &engineAdmissionTestSource{Source: input, accepted: 1}
	checkEnginePassThrough(t, source, input.ids)
	if source.calls != 1 {
		t.Fatalf("got %d admission calls, want 1", source.calls)
	}
}

func TestEngineWithoutAdmissionSource(t *testing.T) {
	source := &engineTestSource{ids: []string{"one", "two"}, end: io.EOF}
	checkEnginePassThrough(t, source, source.ids)
}

func checkEnginePassThrough(t *testing.T, source Source, want []string) {
	t.Helper()
	var ids []string
	sink := engineTestSink(func(e event.Event) error {
		ids = append(ids, e.ID)
		return nil
	})
	stats, err := New(source, NewPipeline(), sink).Run(t.Context())
	if err != nil || !slices.Equal(ids, want) || stats.InputEvents != uint64(len(want)) ||
		stats.PublishedEvents != uint64(len(want)) || stats.DiscardedReadEvents != 0 ||
		stats.TerminationReason != SourceExhausted {
		t.Fatalf("published %v, stats %+v, error %v", ids, stats, err)
	}
}

func TestEngineAdmissionRejected(t *testing.T) {
	input := &engineTestSource{ids: []string{"buffered", "rejected", "unread"}, end: io.EOF}
	source := &engineAdmissionTestSource{Source: input, accepted: 1}
	var ids []string
	sink := engineTestSink(func(e event.Event) error {
		ids = append(ids, e.ID)
		return nil
	})
	stats, err := New(source, NewPipeline(testReorderWindow(t, 5, time.Hour)), sink).Run(t.Context())
	if err != nil || source.calls != 2 || input.reads != 2 || !slices.Equal(ids, []string{"buffered"}) ||
		stats.InputEvents != 1 || stats.PublishedEvents != 1 || stats.DiscardedReadEvents != 1 {
		t.Fatalf("admissions %d, reads %d, published %v, stats %+v, error %v", source.calls, input.reads, ids, stats, err)
	}
}

func TestEngineAdmissionAfterFlushDue(t *testing.T) {
	stage := &pipelineTestTimedStage{}
	stage.flushDue = func(time.Time) ([]event.Event, error) {
		return []event.Event{{ID: "due"}}, nil
	}
	input := interruptibleTestSource{next: func(context.Context) (event.Event, error) {
		stage.active, stage.deadline = true, time.Now()
		return event.Event{Payload: []byte("read")}, nil
	}}
	source := &engineAdmissionTestSource{Source: input, accepted: 1}
	sink := engineTestSink(func(e event.Event) error {
		if e.ID != "due" {
			t.Errorf("published %q, want due", e.ID)
		}
		return nil
	})
	stats, err := New(source, NewPipeline(stage), sink).RunWithLimits(t.Context(), EventLimits{MaxPublishedEvents: 1})
	if err != nil || source.calls != 0 || stats.InputEvents != 0 || stats.DiscardedReadEvents != 1 ||
		stats.DiscardedReadBytes != 4 || stats.PublishedEvents != 1 || stats.TerminationReason != MaxPublishedEvents {
		t.Fatalf("admissions %d, stats %+v, error %v", source.calls, stats, err)
	}
}
