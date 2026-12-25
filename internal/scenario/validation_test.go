package scenario

import (
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
)

func TestValidateTransformerStep(t *testing.T) {
	key := map[string]any{"type": "key", "matcher": map[string]any{"type": "exact", "expected": "orders"}}
	id := map[string]any{"type": "id", "matcher": map[string]any{"type": "regex", "pattern": "^test"}}
	nested := map[string]any{"type": "and", "matchers": []any{
		key, map[string]any{"type": "not", "matcher": id},
	}}
	wantKey := matchconfig.KeyMatcherConfig{Matcher: matchconfig.ExactMatcherConfig{Expected: []byte("orders")}}
	wantID := matchconfig.IDMatcherConfig{Matcher: matchconfig.RegexMatcherConfig{Pattern: "^test"}}

	for _, tt := range []struct {
		name string
		when map[string]any
		want matchconfig.EventMatcherConfig
	}{
		{"without when", nil, nil},
		{"with when", key, wantKey},
		{"nested", nested, matchconfig.AndMatcherConfig{Matchers: []matchconfig.EventMatcherConfig{
			wantKey, matchconfig.NotMatcherConfig{Matcher: wantID},
		}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			params := map[string]any{"probability": 0.7}
			if tt.when != nil {
				params["when"] = tt.when
			}
			got, err := validateTransformerStep(ComponentConfig{Type: "drop", Params: params})
			if err != nil {
				t.Fatal(err)
			}
			want := TransformerStepConfig{Transformer: DropConfig{Probability: 0.7}, Matcher: tt.want}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %#v, want %#v", got, want)
			}
		})
	}
}

func TestValidateTransformerStepsPreservesParams(t *testing.T) {
	params := func() map[string]any {
		return map[string]any{
			"probability": 0.3,
			"when": map[string]any{
				"type":    "payload",
				"matcher": map[string]any{"type": "contains", "expected": "ready"},
			},
		}
	}
	component := ComponentConfig{Type: "duplicate", Params: params()}
	if _, err := validateTransformerSteps([]ComponentConfig{component}); err != nil {
		t.Fatal(err)
	}
	if want := params(); !reflect.DeepEqual(component.Params, want) {
		t.Fatalf("params changed: got %#v, want %#v", component.Params, want)
	}
}

func TestValidateTransformerStepsInvalid(t *testing.T) {
	for _, tt := range []struct {
		name   string
		params map[string]any
		want   string
	}{
		{"matcher", map[string]any{"when": map[string]any{"type": "key"}}, "when: matcher is required"},
		{"when type", map[string]any{"when": "invalid"}, "when"},
		{"transformer", map[string]any{"probability": 2.0}, "probability must be between"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			steps, err := validateTransformerSteps([]ComponentConfig{
				{Type: "duplicate"},
				{Type: "drop", Params: tt.params},
			})
			want := "[1] (drop): " + tt.want
			if steps != nil || err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("got (%v, %v), want nil and error containing %q", steps, err, want)
			}
		})
	}
}

func validDefinition() *Scenario {
	return &Scenario{
		Version: CurrentVersion,
		Name:    "test",
		Source: ComponentConfig{
			Type: "jsonl",
			Params: map[string]any{
				"path": "events.jsonl",
			},
		},
		Sink: ComponentConfig{
			Type: "stdout",
		},
	}
}

func TestValidateDefaults(t *testing.T) {
	sc := validDefinition()

	sc.Transforms = []ComponentConfig{
		{Type: "duplicate"},
		{Type: "drop"},
		{Type: "reorder"},
		{Type: "sync_delay"},
	}

	result, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}

	if result.Seed != DefaultSeed {
		t.Fatalf("unexpected seed: %d", result.Seed)
	}

	expectedSource := JSONLSourceConfig{
		Path:         "events.jsonl",
		MaxEventSize: DefaultMaxEventSize,
	}

	if result.Source != expectedSource {
		t.Fatalf("unexpected source: %#v", result.Source)
	}

	expected := []TransformerStepConfig{
		{Transformer: DuplicateConfig{Probability: 0.2}},
		{Transformer: DropConfig{Probability: 0.05}},
		{Transformer: ReorderConfig{Window: 5}},
		{Transformer: SyncDelayConfig{
			Probability: 0.5,
			MinDelay:    100 * time.Millisecond,
			MaxDelay:    500 * time.Millisecond,
		}},
	}

	if !reflect.DeepEqual(result.Transforms, expected) {
		t.Fatalf(
			"unexpected transforms: %#v",
			result.Transforms,
		)
	}
}

func TestValidateExplicitZeroSeed(t *testing.T) {
	sc := validDefinition()

	seed := int64(0)
	sc.Seed = &seed

	result, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}

	if result.Seed != 0 {
		t.Fatalf("expected zero seed, got %d", result.Seed)
	}
}

func TestValidateEmptyTransforms(t *testing.T) {
	result, err := validDefinition().Validate()
	if err != nil {
		t.Fatal(err)
	}

	if len(result.Transforms) != 0 {
		t.Fatal("expected empty transforms")
	}
}

func TestValidateTransformerOrder(t *testing.T) {
	sc := validDefinition()

	sc.Transforms = []ComponentConfig{
		{
			Type: "drop",
			Params: map[string]any{
				"probability": 0.1,
			},
		},
		{
			Type: "duplicate",
			Params: map[string]any{
				"probability": 1,
			},
		},
		{
			Type: "drop",
			Params: map[string]any{
				"probability": 0,
			},
		},
	}

	result, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}

	expected := []TransformerStepConfig{
		{Transformer: DropConfig{Probability: 0.1}},
		{Transformer: DuplicateConfig{Probability: 1}},
		{Transformer: DropConfig{Probability: 0}},
	}

	if !reflect.DeepEqual(result.Transforms, expected) {
		t.Fatalf(
			"unexpected transformer order: %#v",
			result.Transforms,
		)
	}
}

func TestValidateReorderFlushTimeout(t *testing.T) {
	tests := []struct {
		name    string
		value   any
		want    time.Duration
		wantErr string
	}{
		{name: "omitted"},
		{name: "zero", value: "0s"},
		{name: "milliseconds", value: "500ms", want: 500 * time.Millisecond},
		{name: "seconds", value: "2s", want: 2 * time.Second},
		{name: "negative", value: "-1s", wantErr: "flush_timeout cannot be negative"},
		{name: "invalid duration", value: "invalid", wantErr: "invalid flush_timeout"},
		{name: "integer", value: 500, wantErr: "flush_timeout must be a duration string"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transform := ComponentConfig{Type: "reorder"}
			if tt.value != nil {
				transform.Params = map[string]any{"flush_timeout": tt.value}
			}
			sc := validDefinition()
			sc.Transforms = []ComponentConfig{transform}
			result, err := sc.Validate()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Validate() error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := result.Transforms[0].Transformer.(ReorderConfig).FlushTimeout; got != tt.want {
				t.Errorf("FlushTimeout = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestValidateInvalidTransformers(t *testing.T) {
	tests := []struct {
		name    string
		config  ComponentConfig
		wantErr string
	}{
		{
			name:    "NaN probability",
			config:  ComponentConfig{Type: "drop", Params: map[string]any{"probability": math.NaN()}},
			wantErr: "probability must be between",
		},
		{
			name:    "negative probability",
			config:  ComponentConfig{Type: "drop", Params: map[string]any{"probability": -0.1}},
			wantErr: "probability must be between",
		},
		{
			name:    "invalid window type",
			config:  ComponentConfig{Type: "reorder", Params: map[string]any{"window": "3"}},
			wantErr: "window must be an integer",
		},
		{
			name:    "negative min_delay",
			config:  ComponentConfig{Type: "sync_delay", Params: map[string]any{"min_delay": "-1ms"}},
			wantErr: "min_delay must not be negative",
		},
		{
			name:    "invalid duration type",
			config:  ComponentConfig{Type: "sync_delay", Params: map[string]any{"max_delay": 1}},
			wantErr: "max_delay must be a duration string",
		},
		{
			name:    "explicit null parameter",
			config:  ComponentConfig{Type: "duplicate", Params: map[string]any{"probability": nil}},
			wantErr: "probability must be a number",
		},
		{
			name: "unknown type",
			config: ComponentConfig{
				Type: "unknown",
			},
			wantErr: "unsupported transformer type",
		},
		{
			name: "unknown parameter",
			config: ComponentConfig{
				Type: "duplicate",
				Params: map[string]any{
					"probabilty": 0.5,
				},
			},
			wantErr: "unknown parameters",
		},
		{
			name: "invalid probability",
			config: ComponentConfig{
				Type: "drop",
				Params: map[string]any{
					"probability": 1.5,
				},
			},
			wantErr: "probability must be between",
		},
		{
			name: "invalid probability type",
			config: ComponentConfig{
				Type: "duplicate",
				Params: map[string]any{
					"probability": "0.5",
				},
			},
			wantErr: "probability must be a number",
		},
		{
			name: "invalid window",
			config: ComponentConfig{
				Type: "reorder",
				Params: map[string]any{
					"window": 1,
				},
			},
			wantErr: "reorder window must be between 2 and " + strconv.Itoa(MaxReorderWindow),
		},
		{
			name: "invalid duration",
			config: ComponentConfig{
				Type: "sync_delay",
				Params: map[string]any{
					"min_delay": "invalid",
				},
			},
			wantErr: "invalid min_delay",
		},
		{
			name: "invalid delay range",
			config: ComponentConfig{
				Type: "sync_delay",
				Params: map[string]any{
					"min_delay": "2s",
					"max_delay": "1s",
				},
			},
			wantErr: "max_delay must not be less",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := validDefinition()
			sc.Transforms = []ComponentConfig{tt.config}

			result, err := sc.Validate()

			if err == nil {
				t.Fatal("expected an error")
			}

			if result != nil {
				t.Fatal("expected nil scenario")
			}

			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("unexpected error: %v", err)
			}

			if !strings.Contains(err.Error(), "transforms: [0]") {
				t.Fatalf("missing transformer index: %v", err)
			}
		})
	}
}

func TestValidateInvalidScenario(t *testing.T) {
	tests := []struct {
		name    string
		change  func(*Scenario)
		wantErr string
	}{
		{"unsupported version", func(s *Scenario) { s.Version = CurrentVersion + 1 }, "unsupported scenario version"},
		{"empty name", func(s *Scenario) { s.Name = "" }, "scenario name is required"},
		{"missing source type", func(s *Scenario) { s.Source.Type = "" }, "source: source type is required"},
		{"unsupported source type", func(s *Scenario) { s.Source.Type = "unknown" }, "source: unsupported source type"},
		{"missing JSONL path", func(s *Scenario) { delete(s.Source.Params, "path") }, "source: path is required"},
		{"invalid max_event_size", func(s *Scenario) { s.Source.Params["max_event_size"] = 0 }, "source: max_event_size must be positive"},
		{"unknown source parameter", func(s *Scenario) { s.Source.Params["extra"] = true }, "source: unknown parameters: extra"},
		{"missing sink type", func(s *Scenario) { s.Sink.Type = "" }, "sink: sink type is required"},
		{"unsupported sink type", func(s *Scenario) { s.Sink.Type = "unknown" }, "sink: unsupported sink type"},
		{"unknown sink parameter", func(s *Scenario) { s.Sink.Params = map[string]any{"extra": true} }, "sink: unknown parameters: extra"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := validDefinition()
			tt.change(sc)
			result, err := sc.Validate()
			if result != nil || err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Validate() = (%v, %v), want nil and error containing %q", result, err, tt.wantErr)
			}
		})
	}
}

func TestValidateNilScenario(t *testing.T) {
	var sc *Scenario
	result, err := sc.Validate()
	if result != nil || err == nil || !strings.Contains(err.Error(), "scenario is nil") {
		t.Fatalf("Validate() = (%v, %v), want nil and a nil scenario error", result, err)
	}
}

func TestValidateCustomSyncDelay(t *testing.T) {
	sc := validDefinition()
	sc.Transforms = []ComponentConfig{{
		Type: "sync_delay",
		Params: map[string]any{
			"probability": 0.75,
			"min_delay":   "25ms",
			"max_delay":   "2s",
		},
	}}
	result, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}
	want := []TransformerStepConfig{{Transformer: SyncDelayConfig{
		Probability: 0.75,
		MinDelay:    25 * time.Millisecond,
		MaxDelay:    2 * time.Second,
	}}}
	if !reflect.DeepEqual(result.Transforms, want) {
		t.Fatalf("transforms = %#v, want %#v", result.Transforms, want)
	}
}

func TestReorderRejectsOversizedWindow(t *testing.T) {
	expected_err := "reorder window must be between 2 and " + strconv.Itoa(MaxReorderWindow)
	sc := validDefinition()
	sc.Transforms = []ComponentConfig{{
		Type: "reorder",
		Params: map[string]any{
			"window": 100_001,
		},
	}}
	result, err := sc.Validate()
	if result != nil || err == nil {
		t.Fatal("Expected an error")
	}
	if !strings.Contains(err.Error(), expected_err) {
		t.Fatalf("Expected error: %s, got: %s", expected_err, err.Error())
	}
}
