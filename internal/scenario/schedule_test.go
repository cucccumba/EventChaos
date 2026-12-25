package scenario

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/schedule"
)

func TestValidateSchedule(t *testing.T) {
	tests := []struct {
		name string
		raw  map[string]any
		want schedule.Config
	}{
		{"empty", map[string]any{}, schedule.Config{}},
		{"event start", map[string]any{"start_after_events": 3}, schedule.Config{StartAfterEvents: 3}},
		{"time start", map[string]any{"start_after": "500ms"}, schedule.Config{StartAfter: 500 * time.Millisecond}},
		{"event limit", map[string]any{"max_events": uint64(math.MaxUint64)}, schedule.Config{MaxEvents: math.MaxUint64}},
		{"duration", map[string]any{"duration": "1m"}, schedule.Config{Duration: time.Minute}},
		{
			name: "event start with combined limits",
			raw: map[string]any{
				"start_after_events": 100,
				"max_events":         50,
				"duration":           "30s",
			},
			want: schedule.Config{
				StartAfterEvents: 100,
				MaxEvents:        50,
				Duration:         30 * time.Second,
			},
		},
		{
			name: "time start with combined limits",
			raw: map[string]any{
				"start_after": "5s",
				"max_events":  10,
				"duration":    "2m",
			},
			want: schedule.Config{
				StartAfter: 5 * time.Second,
				MaxEvents:  10,
				Duration:   2 * time.Minute,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validateSchedule(tt.raw)
			if err != nil {
				t.Fatal(err)
			}
			if got == nil || *got != tt.want {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestValidateScheduleInvalid(t *testing.T) {
	tests := []struct {
		name    string
		raw     map[string]any
		wantErr string
	}{
		{"unknown key", map[string]any{"duration": "1s", "limit": 1}, "unknown parameters: limit"},
		{"negative event start", map[string]any{"start_after_events": -1}, "start_after_events must be a non-negative integer"},
		{"negative event limit", map[string]any{"max_events": -1}, "max_events must be a non-negative integer"},
		{"negative time start", map[string]any{"start_after": "-1s"}, "start_after must not be negative"},
		{"negative duration", map[string]any{"duration": "-1s"}, "duration must not be negative"},
		{"string event start", map[string]any{"start_after_events": "10"}, "start_after_events must be a non-negative integer"},
		{"fractional event limit", map[string]any{"max_events": 1.5}, "max_events must be a non-negative integer"},
		{"numeric time start", map[string]any{"start_after": 10}, "start_after must be a duration string"},
		{"nil duration", map[string]any{"duration": nil}, "duration must be a duration string"},
		{"malformed time start", map[string]any{"start_after": "later"}, "invalid start_after"},
		{"malformed duration", map[string]any{"max_events": 2, "duration": "10"}, "invalid duration"},
		{
			name:    "conflicting activation conditions",
			raw:     map[string]any{"start_after": "1s", "start_after_events": 1},
			wantErr: "start_after and start_after_events are mutually exclusive",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validateSchedule(tt.raw)
			if err == nil || got != nil {
				t.Fatalf("got (%v, %v), want nil and error", got, err)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %v, want substring %q", err, tt.wantErr)
			}
		})
	}
}

func TestValidateTransformerStepWithSchedule(t *testing.T) {
	component := ComponentConfig{
		Type: "drop",
		Params: map[string]any{
			"probability": 0.5,
			"schedule": map[string]any{
				"start_after": "10s",
				"duration":    "30s",
				"max_events":  100,
			},
		},
	}
	cfg, err := validateTransformerStep(component)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Transformer != (DropConfig{Probability: 0.5}) || cfg.Matcher != nil {
		t.Errorf("unexpected transformer or matcher: %+v", cfg)
	}
	want := schedule.Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second, MaxEvents: 100}
	if cfg.Schedule == nil || *cfg.Schedule != want {
		t.Errorf("schedule = %+v, want %+v", cfg.Schedule, want)
	}
}

func TestValidateTransformerStepWithoutSchedule(t *testing.T) {
	cfg, err := validateTransformerStep(ComponentConfig{
		Type:   "drop",
		Params: map[string]any{"probability": 0.5},
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Schedule != nil {
		t.Errorf("schedule = %+v, want nil", cfg.Schedule)
	}
}

func TestValidateTransformerStepEmptySchedule(t *testing.T) {
	cfg, err := validateTransformerStep(ComponentConfig{
		Type:   "drop",
		Params: map[string]any{"probability": 0.5, "schedule": map[string]any{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Schedule == nil || *cfg.Schedule != (schedule.Config{}) {
		t.Errorf("schedule = %+v, want empty config", cfg.Schedule)
	}
}

func TestValidateTransformerStepWithMatcherAndSchedule(t *testing.T) {
	cfg, err := validateTransformerStep(ComponentConfig{
		Type: "drop",
		Params: map[string]any{
			"probability": 0.5,
			"when": map[string]any{
				"type":    "key",
				"matcher": map[string]any{"type": "exact", "expected": "orders"},
			},
			"schedule": map[string]any{"start_after_events": 10, "max_events": 20},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Transformer == nil {
		t.Fatal("missing transformer")
	}
	if cfg.Matcher == nil {
		t.Fatal("missing matcher")
	}
	want := schedule.Config{StartAfterEvents: 10, MaxEvents: 20}
	if cfg.Schedule == nil || *cfg.Schedule != want {
		t.Errorf("schedule = %+v, want %+v", cfg.Schedule, want)
	}
}

func TestValidateTransformerStepInvalidSchedule(t *testing.T) {
	for _, tt := range []struct {
		name    string
		raw     any
		wantErr string
	}{
		{"boolean", true, "schedule must be a mapping"},
		{"string", "10s", "schedule must be a mapping"},
		{"explicit nil", nil, "schedule must be a mapping"},
		{"sequence", []any{}, "schedule must be a mapping"},
		{"negative duration", map[string]any{"duration": "-1s"}, "schedule: duration"},
		{"negative event limit", map[string]any{"max_events": -1}, "schedule: max_events"},
		{"unknown key", map[string]any{"unknown": 10}, "schedule: unknown parameters: unknown"},
		{"conflicting starts", map[string]any{"start_after": "1s", "start_after_events": 1}, "schedule: start_after and start_after_events are mutually exclusive"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := validateTransformerStep(ComponentConfig{
				Type:   "drop",
				Params: map[string]any{"probability": 0.5, "schedule": tt.raw},
			})
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, tt.wantErr)
			}
		})
	}
}

func TestValidateTransformerStepPreservesParams(t *testing.T) {
	params := func() map[string]any {
		return map[string]any{
			"probability": 0.5,
			"schedule":    map[string]any{"duration": "10s"},
		}
	}
	component := ComponentConfig{Type: "drop", Params: params()}
	if _, err := validateTransformerStep(component); err != nil {
		t.Fatal(err)
	}
	if want := params(); !reflect.DeepEqual(component.Params, want) {
		t.Fatalf("params changed: got %#v, want %#v", component.Params, want)
	}
}

func TestValidateTransformerStepScheduleWithUnknownParam(t *testing.T) {
	_, err := validateTransformerStep(ComponentConfig{
		Type: "drop",
		Params: map[string]any{
			"probability": 0.5,
			"invalid":     true,
			"schedule":    map[string]any{"duration": "10s"},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "unknown parameters: invalid") {
		t.Fatalf("expected unknown transformer parameter invalid, got %v", err)
	}
}
