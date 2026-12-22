package scenario

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDecodeWithEnv(t *testing.T) {
	input := `
version: 1
name: ${NAME}
seed: ${SEED:-42}

source:
  type: jsonl
  path: "${EVENTS_PATH}"
  max_event_size: ${MAX_SIZE:-1024}

transforms:
  - type: duplicate
    probability: ${PROBABILITY:-0.2}
  - type: reorder
    window: ${WINDOW:-5}
  - type: sync_delay
    min_delay: ${MIN_DELAY:-100ms}

sink:
  type: stdout
`

	lookup := mapLookup(map[string]string{
		"NAME":        "env-scenario",
		"SEED":        "123",
		"EVENTS_PATH": "events.jsonl",
		"PROBABILITY": "0.75",
	})

	sc, err := DecodeWithEnv(
		strings.NewReader(input),
		lookup,
	)
	if err != nil {
		t.Fatal(err)
	}

	result, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}

	if result.Name != "env-scenario" {
		t.Fatal("unexpected scenario name")
	}

	if result.Seed != 123 {
		t.Fatal("unexpected seed")
	}

	source := result.Source.(JSONLSourceConfig)

	if source.Path != "events.jsonl" {
		t.Fatal("unexpected source path")
	}

	if source.MaxEventSize != 1024 {
		t.Fatal("unexpected max event size")
	}

	duplicate := result.Transforms[0].Transformer.(DuplicateConfig)

	if duplicate.Probability != 0.75 {
		t.Fatal("unexpected probability")
	}

	reorder := result.Transforms[1].Transformer.(ReorderConfig)

	if reorder.Window != 5 {
		t.Fatal("unexpected window")
	}

	delay := result.Transforms[2].Transformer.(SyncDelayConfig)

	if delay.MinDelay != 100*time.Millisecond {
		t.Fatal("unexpected minimum delay")
	}
}

func TestDecodeWithEnvQuotedValue(t *testing.T) {
	input := `
version: 1
name: test
source:
  type: jsonl
  path: "${PATH_VALUE}"
sink:
  type: stdout
`

	sc, err := DecodeWithEnv(
		strings.NewReader(input),
		mapLookup(map[string]string{
			"PATH_VALUE": "12345",
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	value := sc.Source.Params["path"]

	if value != "12345" {
		t.Fatalf(
			"expected string, got %T: %v",
			value,
			value,
		)
	}
}

func TestDecodeWithEnvPreservesStructure(t *testing.T) {
	input := `
version: 1
name: test
source:
  type: jsonl
  path: ${EVENTS_PATH}
sink:
  type: stdout
`

	value := "events.jsonl\nseed: 999\n"

	sc, err := DecodeWithEnv(
		strings.NewReader(input),
		mapLookup(map[string]string{
			"EVENTS_PATH": value,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	if sc.Seed != nil {
		t.Fatal("environment value modified YAML structure")
	}

	if sc.Source.Params["path"] != value {
		t.Fatal("environment value was modified")
	}
}

func TestDecodeWithEnvMissingVariable(t *testing.T) {
	input := `
version: 1
name: test
source:
  type: jsonl
  path: ${MISSING}
sink:
  type: stdout
`

	_, err := DecodeWithEnv(
		strings.NewReader(input),
		mapLookup(nil),
	)

	if err == nil {
		t.Fatal("expected an error")
	}

	if !strings.Contains(
		err.Error(),
		"environment variable MISSING is not set",
	) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestDecodeWithEnvUnknownField(t *testing.T) {
	input := `
version: 1
name: ${NAME}
unknown_field: true
`

	_, err := DecodeWithEnv(
		strings.NewReader(input),
		mapLookup(map[string]string{
			"NAME": "test",
		}),
	)

	if err == nil {
		t.Fatal("expected an error")
	}

	if !strings.Contains(err.Error(), "field unknown_field") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestDecodeWithEnvParameters(t *testing.T) {
	const input = `
sink:
  headers:
    ${HEADER}: "Bearer ${TOKEN}"
  values:
    - !!str ${NUMBER}
    - ${ENABLED}
    - ${EMPTY}
`
	sc, err := DecodeWithEnv(strings.NewReader(input), mapLookup(map[string]string{
		"HEADER":  "Authorization",
		"TOKEN":   "abc",
		"NUMBER":  "123",
		"ENABLED": "true",
		"EMPTY":   "",
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"headers": map[string]any{"${HEADER}": "Bearer abc"},
		"values":  []any{"123", true, ""},
	}
	if !reflect.DeepEqual(sc.Sink.Params, want) {
		t.Fatalf("sink parameters = %#v, want %#v", sc.Sink.Params, want)
	}
}

func TestDecodeWithEnvAlias(t *testing.T) {
	const input = "name: &label ${LABEL}\ndescription: *label\n"
	const value = "${SECOND}"
	sc, err := DecodeWithEnv(strings.NewReader(input), mapLookup(map[string]string{
		"LABEL":  value,
		"SECOND": "expanded twice",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if sc.Name != value || sc.Description != value {
		t.Fatalf("anchor = %q, alias = %q, want %q for both", sc.Name, sc.Description, value)
	}
}

func TestDecodeWithEnvInvalidNumber(t *testing.T) {
	const input = `
version: 1
name: test
source:
  type: jsonl
  path: events.jsonl
  max_event_size: ${SIZE}
sink:
  type: stdout
`
	sc, err := DecodeWithEnv(strings.NewReader(input), mapLookup(map[string]string{"SIZE": "large"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sc.Validate(); err == nil || !strings.Contains(err.Error(), "max_event_size must be an integer") {
		t.Fatalf("expected max_event_size validation error, got %v", err)
	}
}

func TestDecodeWithEnvInvalidYAML(t *testing.T) {
	for _, tc := range []struct {
		name, input, wantErr string
	}{
		{"duplicate key", "name: ${NAME}\nname: duplicate\n", "already defined"},
		{"multiple documents", "name: ${NAME}\n---\nname: second\n", "multiple YAML documents"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeWithEnv(strings.NewReader(tc.input), mapLookup(map[string]string{"NAME": "first"}))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestDecodeUsesEnvironment(t *testing.T) {
	t.Setenv("EVENTCHAOS_TEST_NAME", "from environment")
	sc, err := Decode(strings.NewReader("name: ${EVENTCHAOS_TEST_NAME}"))
	if err != nil {
		t.Fatal(err)
	}
	if sc.Name != "from environment" {
		t.Fatalf("unexpected scenario name %q", sc.Name)
	}
}
