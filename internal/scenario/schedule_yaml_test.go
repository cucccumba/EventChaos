package scenario

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/schedule"
)

func scheduleScenarioYAML(transforms string) string {
	return `
version: 1
name: scheduled-transform
seed: 42

source:
  type: jsonl
  path: events.jsonl

transforms:
` + transforms + `

sink:
  type: stdout
`
}

func decodeScheduleScenario(transforms string) (*ValidatedScenario, error) {
	sc, err := Decode(strings.NewReader(scheduleScenarioYAML(transforms)))
	if err != nil {
		return nil, err
	}
	return sc.Validate()
}

func TestDecodeValidSchedules(t *testing.T) {
	t.Setenv("EVENTCHAOS_TEST_DURATION", "45s")
	const drop = `  - type: drop
    probability: 0.5
    schedule: `
	tests := []struct {
		name string
		yaml string
		want schedule.Config
	}{
		{
			name: "time based",
			yaml: `
  - type: drop
    probability: 0.5
    schedule:
      start_after: 10s
      duration: 30s`,
			want: schedule.Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second},
		},
		{
			name: "event based",
			yaml: `
  - type: duplicate
    probability: 1
    schedule:
      start_after_events: 100
      max_events: 50`,
			want: schedule.Config{StartAfterEvents: 100, MaxEvents: 50},
		},
		{
			name: "combined limits",
			yaml: `
  - type: reorder
    window: 5
    schedule:
      start_after_events: 10
      max_events: 100
      duration: 1m`,
			want: schedule.Config{StartAfterEvents: 10, MaxEvents: 100, Duration: time.Minute},
		},
		{"empty", drop + "{}", schedule.Config{}},
		{"milliseconds", drop + "{start_after: 500ms}", schedule.Config{StartAfter: 500 * time.Millisecond}},
		{"compound duration", drop + "{duration: 1m30s}", schedule.Config{Duration: 90 * time.Second}},
		{"zero duration", drop + "{duration: 0s}", schedule.Config{}},
		{"zero event limit", drop + "{max_events: 0}", schedule.Config{}},
		{"time start with event limit", drop + "{start_after: 10s, max_events: 100}", schedule.Config{StartAfter: 10 * time.Second, MaxEvents: 100}},
		{"max uint64", drop + "{max_events: 18446744073709551615}", schedule.Config{MaxEvents: math.MaxUint64}},
		{"environment substitution", drop + `{duration: "${EVENTCHAOS_TEST_DURATION}"}`, schedule.Config{Duration: 45 * time.Second}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := decodeScheduleScenario(tt.yaml)
			if err != nil {
				t.Fatal(err)
			}
			if len(cfg.Transforms) != 1 {
				t.Fatalf("got %d transforms, want 1", len(cfg.Transforms))
			}
			if got := cfg.Transforms[0].Schedule; got == nil || *got != tt.want {
				t.Errorf("schedule = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestDecodeInvalidSchedules(t *testing.T) {
	tests := []struct {
		name     string
		schedule string
		wantErr  string
	}{
		{"boolean schedule", "true", "schedule must be a mapping"},
		{"null schedule", "null", "schedule must be a mapping"},
		{"sequence schedule", "[]", "schedule must be a mapping"},
		{"string schedule", `"10s"`, "schedule must be a mapping"},
		{"numeric schedule", "123", "schedule must be a mapping"},
		{"negative duration", "{duration: -1s}", "duration must not be negative"},
		{"numeric duration", "{duration: 10}", "duration must be a duration string"},
		{"malformed duration", "{duration: invalid}", "invalid duration"},
		{"negative time start", "{start_after: -1s}", "start_after must not be negative"},
		{"negative event limit", "{max_events: -1}", "non-negative integer"},
		{"fractional event limit", "{max_events: 1.5}", "non-negative integer"},
		{"integral float event limit", "{max_events: 100.0}", "non-negative integer"},
		{"quoted event limit", `{max_events: "100"}`, "non-negative integer"},
		{"boolean event limit", "{max_events: true}", "non-negative integer"},
		{"null event limit", "{max_events: null}", "non-negative integer"},
		{"negative event start", "{start_after_events: -1}", "non-negative integer"},
		{"conflicting starts", "{start_after: 10s, start_after_events: 1}", "mutually exclusive"},
		{"unknown key", "{unknown: 10}", "unknown"},
		{"uint64 overflow", "{max_events: 18446744073709551616}", "max_events"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := `
  - type: drop
    probability: 0.5
    schedule: ` + tt.schedule
			cfg, err := decodeScheduleScenario(raw)
			if err == nil || cfg != nil {
				t.Fatalf("got (%v, %v), want nil and error", cfg, err)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want substring %q", err, tt.wantErr)
			}
		})
	}
}

func TestDecodeScheduleWithMatcher(t *testing.T) {
	cfg, err := decodeScheduleScenario(`
  - type: drop
    probability: 0.5
    when:
      type: key
      matcher:
        type: exact
        expected: orders
    schedule:
      start_after_events: 10
      max_events: 50
      duration: 30s`)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Transforms) != 1 {
		t.Fatalf("got %d transforms, want 1", len(cfg.Transforms))
	}
	step := cfg.Transforms[0]
	if step.Matcher == nil {
		t.Fatal("missing matcher")
	}
	want := schedule.Config{StartAfterEvents: 10, MaxEvents: 50, Duration: 30 * time.Second}
	if step.Schedule == nil || *step.Schedule != want {
		t.Errorf("schedule = %+v, want %+v", step.Schedule, want)
	}
}

func TestDecodeMixedSchedules(t *testing.T) {
	cfg, err := decodeScheduleScenario(`
  - type: drop
    probability: 0.2
    schedule:
      start_after: 5s
      duration: 30s

  - type: duplicate
    probability: 0.5

  - type: reorder
    window: 5
    schedule:
      start_after_events: 100
      max_events: 50

  - type: drop
    probability: 0.1
    schedule: {}`)
	if err != nil {
		t.Fatal(err)
	}
	want := []TransformerStepConfig{
		{
			Transformer: DropConfig{Probability: 0.2},
			Schedule:    &schedule.Config{StartAfter: 5 * time.Second, Duration: 30 * time.Second},
		},
		{Transformer: DuplicateConfig{Probability: 0.5}},
		{
			Transformer: ReorderConfig{Window: 5},
			Schedule:    &schedule.Config{StartAfterEvents: 100, MaxEvents: 50},
		},
		{Transformer: DropConfig{Probability: 0.1}, Schedule: &schedule.Config{}},
	}
	if len(cfg.Transforms) != len(want) {
		t.Fatalf("got %d transforms, want %d", len(cfg.Transforms), len(want))
	}
	for i, step := range cfg.Transforms {
		if !reflect.DeepEqual(step.Transformer, want[i].Transformer) {
			t.Errorf("step %d: transformer = %#v, want %#v", i, step.Transformer, want[i].Transformer)
		}
		if !reflect.DeepEqual(step.Schedule, want[i].Schedule) {
			t.Errorf("step %d: schedule = %+v, want %+v", i, step.Schedule, want[i].Schedule)
		}
	}
}

func TestDecodeScheduleErrorContext(t *testing.T) {
	_, err := decodeScheduleScenario(`
  - type: duplicate
    probability: 0.5

  - type: drop
    probability: 0.3
    schedule:
      duration: -10s`)
	if err == nil {
		t.Fatal("expected validation error")
	}
	for _, part := range []string{"transforms", "[1]", "drop", "schedule", "duration"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("error %q does not contain %q", err, part)
		}
	}
}

func TestDecodeDuplicateScheduleKeys(t *testing.T) {
	for _, tt := range []struct {
		name string
		yaml string
	}{
		{"duplicate duration", `
  - type: drop
    probability: 0.5
    schedule:
      duration: 10s
      duration: 30s`},
		{"duplicate schedule", `
  - type: drop
    probability: 0.5
    schedule:
      duration: 10s
    schedule:
      duration: 30s`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Decode(strings.NewReader(scheduleScenarioYAML(tt.yaml))); err == nil {
				t.Fatal("Decode accepted duplicate YAML keys")
			}
		})
	}
}
