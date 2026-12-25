package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cucccumba/eventchaos/internal/report"
)

func scheduleInput(ids ...int) string {
	var b strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&b, "{\"id\":%d}\n", id)
	}
	return b.String()
}

func runScheduleReport(t *testing.T, input, transforms, options, wantReason string) (*report.ExecutionStats, string) {
	t.Helper()
	source := filepath.Join(t.TempDir(), "events.jsonl")
	if err := os.WriteFile(source, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	scenario := fmt.Sprintf(`
version: 1
name: schedule-metrics
seed: 42

source:
  type: jsonl
  path: %q

transforms:
%s

sink:
  type: stdout

%s
`, source, transforms, options)

	var output bytes.Buffer
	result := runSuccessfulScenario(t, t.Context(), scenario, &output, wantReason)
	if result.Stats == nil {
		t.Fatal("missing execution stats")
	}
	return result.Stats, output.String()
}

func checkScheduleReport(t *testing.T, stats *report.ExecutionStats, inputs, published uint64, want ...report.TransformerStats) {
	t.Helper()
	if stats.InputEvents != inputs || stats.PublishedEvents != published {
		t.Errorf("input/published = %d/%d, want %d/%d", stats.InputEvents, stats.PublishedEvents, inputs, published)
	}
	if !slices.Equal(stats.Transformers, want) {
		t.Fatalf("transformers = %+v, want %+v", stats.Transformers, want)
	}
}

func TestCLISchedulePendingReport(t *testing.T) {
	input := scheduleInput(1, 2, 3, 4, 5)
	stats, output := runScheduleReport(t, input, `
  - type: drop
    probability: 1
    schedule:
      start_after_events: 100`, "", "source_exhausted")

	if output != input {
		t.Errorf("output = %q, want %q", output, input)
	}
	checkScheduleReport(t, stats, 5, 5, report.TransformerStats{
		Name: "drop", Scheduled: true, ScheduleState: "pending",
		ScheduleSkippedEvents: 5,
	})
}

func TestCLIScheduleActiveReport(t *testing.T) {
	input := scheduleInput(1, 2, 3, 4, 5)
	stats, output := runScheduleReport(t, input, `
  - type: duplicate
    probability: 1
    schedule:
      start_after_events: 2
      max_events: 100`, "", "source_exhausted")

	if want := scheduleInput(1, 2, 3, 3, 4, 4, 5, 5); output != want {
		t.Errorf("output = %q, want %q", output, want)
	}
	checkScheduleReport(t, stats, 5, 8, report.TransformerStats{
		Name: "duplicate", Scheduled: true, ScheduleState: "active",
		ScheduleAllowedEvents: 3, ScheduleSkippedEvents: 2,
		InputEvents: 3, OutputEvents: 6, AddedEvents: 3,
	})
}

func TestCLIScheduleExpiredReport(t *testing.T) {
	input := scheduleInput(1, 2, 3, 4, 5, 6, 7, 8)
	stats, output := runScheduleReport(t, input, `
  - type: drop
    probability: 1
    schedule:
      start_after_events: 2
      max_events: 3`, "", "source_exhausted")

	if want := scheduleInput(1, 2, 6, 7, 8); output != want {
		t.Errorf("output = %q, want %q", output, want)
	}
	checkScheduleReport(t, stats, 8, 5, report.TransformerStats{
		Name: "drop", Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 3, ScheduleSkippedEvents: 5,
		InputEvents: 3, RemovedEvents: 3,
	})
}

func TestCLIScheduleWithMatcherReport(t *testing.T) {
	input := scheduleInput(2, 2, 1, 2, 2)
	stats, output := runScheduleReport(t, input, `
  - type: duplicate
    probability: 1
    schedule:
      start_after_events: 1
      max_events: 3
    when:
      type: payload
      matcher:
        type: exact
        expected: '{"id":2}'`, "", "source_exhausted")

	if want := scheduleInput(2, 2, 2, 1, 2, 2, 2); output != want {
		t.Errorf("output = %q, want %q", output, want)
	}
	checkScheduleReport(t, stats, 5, 7, report.TransformerStats{
		Name: "duplicate", Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 3, ScheduleSkippedEvents: 2,
		Conditional: true, MatchedEvents: 2, SkippedEvents: 1,
		InputEvents: 2, OutputEvents: 4, AddedEvents: 2,
	})
	stage := stats.Transformers[0]
	if stage.ScheduleAllowedEvents+stage.ScheduleSkippedEvents != stats.InputEvents {
		t.Errorf("inconsistent schedule metrics: %+v", stats)
	}
	if stage.MatchedEvents+stage.SkippedEvents != stage.ScheduleAllowedEvents {
		t.Errorf("inconsistent matcher metrics: %+v", stage)
	}
}

func TestCLIMultipleSchedulesReport(t *testing.T) {
	input := scheduleInput(1, 2, 3, 4, 5)
	stats, output := runScheduleReport(t, input, `
  - type: duplicate
    probability: 1
    schedule:
      max_events: 2

  - type: drop
    probability: 1
    schedule:
      start_after_events: 1
      max_events: 2`, "", "source_exhausted")

	if output != input {
		t.Errorf("output = %q, want %q", output, input)
	}
	checkScheduleReport(t, stats, 5, 5,
		report.TransformerStats{
			Index: 0, Name: "duplicate", Scheduled: true, ScheduleState: "expired",
			ScheduleAllowedEvents: 2, ScheduleSkippedEvents: 3,
			InputEvents: 2, OutputEvents: 4, AddedEvents: 2,
		},
		report.TransformerStats{
			Index: 1, Name: "drop", Scheduled: true, ScheduleState: "expired",
			ScheduleAllowedEvents: 2, ScheduleSkippedEvents: 5,
			InputEvents: 2, RemovedEvents: 2,
		},
	)
}

func TestCLIScheduledReorderReport(t *testing.T) {
	input := scheduleInput(1, 2, 3, 4, 5, 6)
	stats, output := runScheduleReport(t, input, `
  - type: reorder
    window: 10
    schedule:
      max_events: 3`, "", "source_exhausted")

	lines := strings.Split(strings.TrimSuffix(output, "\n"), "\n")
	if len(lines) != 6 {
		t.Fatalf("got %d events, want 6", len(lines))
	}
	// Only the first three events may be shuffled before the schedule expires.
	slices.Sort(lines[:3])
	if got := strings.Join(lines, "\n") + "\n"; got != input {
		t.Errorf("output after sorting prefix = %q, want %q", got, input)
	}
	if stats.InputEvents != 6 || stats.PublishedEvents != 6 || len(stats.Transformers) != 1 {
		t.Fatalf("unexpected execution stats: %+v", stats)
	}
	stage := stats.Transformers[0]
	if stage.Name != "reorder" || !stage.Scheduled || stage.ScheduleState != "expired" ||
		stage.ScheduleAllowedEvents != 3 || stage.ScheduleSkippedEvents != 3 ||
		stage.InputEvents != 3 || stage.OutputEvents != 3 || stage.BufferedEvents != 0 || stage.FlushErrors != 0 {
		t.Errorf("unexpected reorder stats: %+v", stage)
	}
}

func TestCLIScheduleWithLimitsReport(t *testing.T) {
	input := scheduleInput(1, 2, 3, 4, 5, 6)
	stats, output := runScheduleReport(t, input, `
  - type: duplicate
    probability: 1
    schedule:
      start_after_events: 2
      max_events: 10`, `
limits:
  max_published_events: 5`, "max_published_events")

	if want := scheduleInput(1, 2, 3, 3, 4); output != want {
		t.Errorf("output = %q, want %q", output, want)
	}
	checkScheduleReport(t, stats, 4, 5, report.TransformerStats{
		Name: "duplicate", Scheduled: true, ScheduleState: "active",
		ScheduleAllowedEvents: 2, ScheduleSkippedEvents: 2,
		InputEvents: 2, OutputEvents: 4, AddedEvents: 2,
	})
}
