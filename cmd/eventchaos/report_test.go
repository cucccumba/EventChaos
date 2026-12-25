package main

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/cucccumba/eventchaos/internal/engine"
)

func TestPrintTransformerScheduleStats(t *testing.T) {
	tests := []struct {
		name    string
		state   string
		allowed uint64
		skipped uint64
		want    string
	}{
		{
			name:    "pending",
			state:   "pending",
			skipped: 25,
			want:    "    schedule: state=pending, allowed=0, skipped=25\n",
		},
		{
			name:    "active",
			state:   "active",
			allowed: 15,
			skipped: 10,
			want:    "    schedule: state=active, allowed=15, skipped=10\n",
		},
		{
			name:    "expired",
			state:   "expired",
			allowed: 50,
			skipped: 150,
			want:    "    schedule: state=expired, allowed=50, skipped=150\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer

			err := printTransformerStats(
				&output,
				[]engine.TransformerStats{
					{
						Name:                  "drop",
						Scheduled:             true,
						ScheduleState:         tt.state,
						ScheduleAllowedEvents: tt.allowed,
						ScheduleSkippedEvents: tt.skipped,
					},
				},
			)
			if err != nil {
				t.Fatal(err)
			}

			if !strings.HasSuffix(output.String(), tt.want) {
				t.Errorf(
					"output = %q, want suffix %q",
					output.String(),
					tt.want,
				)
			}
		})
	}
}

func TestPrintTransformerStatsWithoutSchedule(t *testing.T) {
	var output bytes.Buffer

	err := printTransformerStats(
		&output,
		[]engine.TransformerStats{
			{
				Name:         "duplicate",
				InputEvents:  10,
				OutputEvents: 20,
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if strings.Contains(output.String(), "schedule:") {
		t.Errorf("unexpected schedule output: %s", output.String())
	}
}

func TestPrintTransformerMixedSchedules(t *testing.T) {
	transformers := []engine.TransformerStats{
		{
			Name:                  "drop",
			Scheduled:             true,
			ScheduleState:         "expired",
			ScheduleAllowedEvents: 10,
			ScheduleSkippedEvents: 20,
		},
		{Name: "duplicate"},
		{
			Name:                  "reorder",
			Scheduled:             true,
			ScheduleState:         "active",
			ScheduleAllowedEvents: 5,
		},
	}
	var output bytes.Buffer
	if err := printTransformerStats(&output, transformers); err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSuffix(output.String(), "\n"), "\n")
	want := []string{
		"[0] drop:",
		"    schedule: state=expired, allowed=10, skipped=20",
		"[1] duplicate:",
		"[2] reorder:",
		"    schedule: state=active, allowed=5, skipped=0",
	}
	if len(lines) != len(want) {
		t.Fatalf("got %d lines, want %d: %q", len(lines), len(want), output.String())
	}
	for i, prefix := range want {
		if !strings.HasPrefix(lines[i], prefix) {
			t.Errorf("line %d = %q, want prefix %q", i+1, lines[i], prefix)
		}
	}
}

func TestPrintTransformerScheduleWithMatcher(t *testing.T) {
	transformers := []engine.TransformerStats{{
		Name:                  "drop",
		Conditional:           true,
		MatchedEvents:         30,
		SkippedEvents:         20,
		Scheduled:             true,
		ScheduleState:         "expired",
		ScheduleAllowedEvents: 50,
		ScheduleSkippedEvents: 150,
	}}
	var output bytes.Buffer
	if err := printTransformerStats(&output, transformers); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"conditional=true, matched=30, skipped=20\n",
		"schedule: state=expired, allowed=50, skipped=150\n",
	} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("output %q does not contain %q", output.String(), want)
		}
	}
}

type failAfterFirstWrite struct {
	writes int
	err    error
}

func (w *failAfterFirstWrite) Write(p []byte) (int, error) {
	w.writes++
	if w.writes > 1 {
		return 0, w.err
	}
	return len(p), nil
}

func TestPrintTransformerScheduleWriteError(t *testing.T) {
	failure := errors.New("schedule write failed")
	writer := &failAfterFirstWrite{err: failure}
	err := printTransformerStats(writer, []engine.TransformerStats{{
		Name:          "drop",
		Scheduled:     true,
		ScheduleState: "active",
	}})
	if !errors.Is(err, failure) {
		t.Fatalf("got error %v, want %v", err, failure)
	}
	if writer.writes != 2 {
		t.Errorf("got %d writes, want 2", writer.writes)
	}
}
