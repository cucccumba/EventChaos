package runner

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func scheduledEvents(ids ...int) string {
	var result strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&result, "{\"id\":%d}\n", id)
	}
	return result.String()
}

func runScheduledScenario(t *testing.T, input, transforms, options string) (Result, string, error) {
	t.Helper()
	path := writeEvents(t, input)
	raw := fmt.Sprintf(`
version: 1
name: scheduled-stream
seed: 42

source:
  type: jsonl
  path: %q

transforms:
%s

sink:
  type: stdout

%s
`, path, transforms, options)
	definition, err := scenario.Decode(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	result, err := Run(t.Context(), definition, &output)
	return result, output.String(), err
}

func checkScheduledStats(t *testing.T, stats engine.Stats, inputs, published uint64, stages int) {
	t.Helper()
	if stats.InputEvents != inputs || stats.PublishedEvents != published || len(stats.Transformers) != stages {
		t.Fatalf("want %d inputs, %d publications and %d stages, got %+v", inputs, published, stages, stats)
	}
}

func TestRunScheduledDrop(t *testing.T) {
	input := scheduledEvents(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
	result, output, err := runScheduledScenario(t, input, `
  - type: drop
    probability: 1
    schedule:
      start_after_events: 3
      max_events: 4`, "")
	if err != nil {
		t.Fatal(err)
	}
	if want := scheduledEvents(1, 2, 3, 8, 9, 10); output != want {
		t.Fatalf("got %q, want %q", output, want)
	}
	checkScheduledStats(t, result.Stats, 10, 6, 1)
	tr := result.Stats.Transformers[0]
	if tr.InputEvents != 4 || tr.OutputEvents != 0 || tr.RemovedEvents != 4 {
		t.Errorf("unexpected drop stats: %+v", tr)
	}
}

func TestRunScheduledDuplicate(t *testing.T) {
	input := scheduledEvents(1, 2, 3, 4, 5, 6, 7)
	result, output, err := runScheduledScenario(t, input, `
  - type: duplicate
    probability: 1
    schedule:
      start_after_events: 2
      max_events: 3`, "")
	if err != nil {
		t.Fatal(err)
	}
	if want := scheduledEvents(1, 2, 3, 3, 4, 4, 5, 5, 6, 7); output != want {
		t.Fatalf("got %q, want %q", output, want)
	}
	checkScheduledStats(t, result.Stats, 7, 10, 1)
	tr := result.Stats.Transformers[0]
	if tr.InputEvents != 3 || tr.OutputEvents != 6 || tr.AddedEvents != 3 {
		t.Errorf("unexpected duplicate stats: %+v", tr)
	}
}

func TestRunScheduledReorder(t *testing.T) {
	input := scheduledEvents(1, 2, 3, 4, 5, 6)
	result, output, err := runScheduledScenario(t, input, `
  - type: reorder
    window: 10
    schedule:
      max_events: 3`, "")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(output, "\n"), "\n")
	if len(lines) != 6 {
		t.Fatalf("got %d events, want 6", len(lines))
	}
	// Only the flushed prefix may be shuffled. Later events must follow it in order.
	slices.Sort(lines[:3])
	if got := strings.Join(lines, "\n") + "\n"; got != input {
		t.Errorf("after sorting the first three events got %q, want %q", got, input)
	}
	checkScheduledStats(t, result.Stats, 6, 6, 1)
	tr := result.Stats.Transformers[0]
	if tr.InputEvents != 3 || tr.OutputEvents != 3 || tr.BufferedEvents != 0 {
		t.Errorf("unexpected reorder stats: %+v", tr)
	}
}

func TestRunScheduledWhen(t *testing.T) {
	input := scheduledEvents(2, 2, 1, 2, 2)
	result, output, err := runScheduledScenario(t, input, `
  - type: duplicate
    probability: 1
    schedule:
      start_after_events: 1
      max_events: 3
    when:
      type: payload
      matcher:
        type: exact
        expected: '{"id":2}'`, "")
	if err != nil {
		t.Fatal(err)
	}
	if want := scheduledEvents(2, 2, 2, 1, 2, 2, 2); output != want {
		t.Fatalf("got %q, want %q", output, want)
	}
	checkScheduledStats(t, result.Stats, 5, 7, 1)
	tr := result.Stats.Transformers[0]
	if tr.MatchedEvents != 2 || tr.SkippedEvents != 1 ||
		tr.InputEvents != 2 || tr.OutputEvents != 4 || tr.AddedEvents != 2 {
		t.Errorf("unexpected conditional duplicate stats: %+v", tr)
	}
}

func TestRunMultipleSchedules(t *testing.T) {
	input := scheduledEvents(1, 2, 3, 4, 5)
	result, output, err := runScheduledScenario(t, input, `
  - type: duplicate
    probability: 1
    schedule:
      max_events: 2

  - type: drop
    probability: 1
    schedule:
      start_after_events: 1
      max_events: 2`, "")
	if err != nil {
		t.Fatal(err)
	}
	if output != input {
		t.Fatalf("got %q, want %q", output, input)
	}
	checkScheduledStats(t, result.Stats, 5, 5, 2)
	duplicate, drop := result.Stats.Transformers[0], result.Stats.Transformers[1]
	if duplicate.InputEvents != 2 || duplicate.OutputEvents != 4 ||
		duplicate.AddedEvents != 2 || duplicate.RemovedEvents != 0 {
		t.Errorf("unexpected duplicate stats: %+v", duplicate)
	}
	if drop.InputEvents != 2 || drop.OutputEvents != 0 || drop.AddedEvents != 0 || drop.RemovedEvents != 2 {
		t.Errorf("unexpected drop stats: %+v", drop)
	}
}

func TestRunScheduleDelayedStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := scheduledEvents(1, 2, 3, 4, 5)
		result, output, err := runScheduledScenario(t, input, `
  - type: drop
    probability: 1
    schedule:
      start_after: 1h
      duration: 30s`, "")
		if err != nil {
			t.Fatal(err)
		}
		if output != input {
			t.Fatalf("got %q, want %q", output, input)
		}
		stats := result.Stats
		checkScheduledStats(t, stats, 5, 5, 1)
		if stats.TerminationReason != engine.SourceExhausted || stats.Duration != 0 {
			t.Errorf("expected immediate EOF, got %+v", stats)
		}
		tr := stats.Transformers[0]
		if tr.InputEvents != 0 || tr.OutputEvents != 0 || tr.RemovedEvents != 0 {
			t.Errorf("unexpected drop stats: %+v", tr)
		}
	})
}

func TestRunScheduleWithLimits(t *testing.T) {
	input := scheduledEvents(1, 2, 3, 4, 5, 6, 7, 8)
	result, output, err := runScheduledScenario(t, input, `
  - type: duplicate
    probability: 1
    schedule:
      start_after_events: 2
      max_events: 10`, `
limits:
  max_published_events: 5`)
	if err != nil {
		t.Fatal(err)
	}
	if want := scheduledEvents(1, 2, 3, 3, 4); output != want {
		t.Fatalf("got %q, want %q", output, want)
	}
	checkScheduledStats(t, result.Stats, 4, 5, 1)
	if got := result.Stats.TerminationReason; got != engine.MaxPublishedEvents {
		t.Errorf("termination reason = %v, want MaxPublishedEvents", got)
	}
	tr := result.Stats.Transformers[0]
	if tr.InputEvents != 2 || tr.OutputEvents != 4 || tr.AddedEvents != 2 {
		t.Errorf("unexpected duplicate stats: %+v", tr)
	}
}

func TestRunInvalidSchedule(t *testing.T) {
	_, output, err := runScheduledScenario(t, scheduledEvents(1, 2, 3), `
  - type: drop
    probability: 0.5
    schedule:
      start_after: 10s
      start_after_events: 5`, "")
	if err == nil {
		t.Fatal("expected validation error")
	}
	for _, part := range []string{"validate scenario", "transforms", "[0]", "drop", "schedule", "mutually exclusive"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("error %q does not contain %q", err, part)
		}
	}
	if output != "" {
		t.Errorf("invalid scenario published %q", output)
	}
}

func TestRunScheduleDeterminism(t *testing.T) {
	input := scheduledEvents(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
	const transforms = `
  - type: reorder
    window: 5
    schedule:
      start_after_events: 2
      max_events: 7

  - type: duplicate
    probability: 0.5
    schedule:
      max_events: 8`
	first, firstOutput, err := runScheduledScenario(t, input, transforms, "")
	if err != nil {
		t.Fatal(err)
	}
	second, secondOutput, err := runScheduledScenario(t, input, transforms, "")
	if err != nil {
		t.Fatal(err)
	}
	if firstOutput != secondOutput {
		t.Errorf("non-deterministic output:\nfirst: %s\nsecond: %s", firstOutput, secondOutput)
	}
	stages := first.Stats.Transformers
	if len(stages) != 2 || stages[0].InputEvents != 7 || stages[1].InputEvents != 8 {
		t.Fatalf("unexpected scheduled transformer stats: %+v", stages)
	}
	if !slices.Equal(stages, second.Stats.Transformers) {
		t.Errorf("transformer stats differ: %+v vs %+v", stages, second.Stats.Transformers)
	}
}
