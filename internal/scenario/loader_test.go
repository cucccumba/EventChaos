package scenario

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const validScenario = `
version: 1
name: unreliable-stream
description: Test scenario
seed: 0

source:
  type: jsonl
  path: examples/events.jsonl

transforms:
  - type: duplicate
    probability: 0.2
  - type: reorder
    window: 5
  - type: duplicate
    probability: 0.5

sink:
  type: stdout
`

func TestDecodeLimits(t *testing.T) {
	for _, tc := range []struct {
		name, yaml    string
		duration      time.Duration
		input, output uint64
	}{
		{name: "omitted"},
		{
			name:     "positive limits",
			yaml:     "limits:\n  max_duration: 5m\n  max_input_events: 10000\n  max_published_events: 15000\n",
			duration: 5 * time.Minute,
			input:    10000,
			output:   15000,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc, err := Decode(strings.NewReader(validScenario + tc.yaml))
			if err != nil {
				t.Fatal(err)
			}
			limits := sc.Limits
			present := tc.yaml != ""
			if (limits.MaxDuration != nil) != present || (limits.MaxInputEvents != nil) != present || (limits.MaxPublishedEvents != nil) != present {
				t.Fatalf("unexpected limit presence: %+v", limits)
			}
			cfg, err := sc.Validate()
			if err != nil {
				t.Fatal(err)
			}
			if cfg.MaxDuration != tc.duration || cfg.MaxInputEvents != tc.input || cfg.MaxPublishedEvents != tc.output {
				t.Fatalf("validated limits = (%v, %d, %d), want (%v, %d, %d)",
					cfg.MaxDuration, cfg.MaxInputEvents, cfg.MaxPublishedEvents, tc.duration, tc.input, tc.output)
			}
		})
	}
}

func TestDecodeNullLimits(t *testing.T) {
	for _, field := range []string{"max_input_events", "max_published_events", "max_duration"} {
		for _, value := range []string{"null", "", "~", "NULL"} {
			t.Run(field+"="+value, func(t *testing.T) {
				input := validScenario + "limits:\n  " + field + ": " + value + "\n"
				_, err := Decode(strings.NewReader(input))
				want := "limits." + field + " must not be null"
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("got %v, want error containing %q", err, want)
				}
			})
		}
	}
}

func TestDecodeLimitsMapping(t *testing.T) {
	for _, tc := range []struct{ yaml, want string }{
		{"limits: null", "limits must not be null"},
		{"limits:", "limits must not be null"},
		{"limits: {<<: {max_input_events: null}}", "limits.max_input_events must not be null"},
		{"limits: {typo: 1}", "field typo not found"},
		{"limits: {}", ""},
		{"limits: {max_input_events: 100}", ""},
	} {
		t.Run(tc.yaml, func(t *testing.T) {
			sc, err := Decode(strings.NewReader(validScenario + tc.yaml))
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("got %v, want error containing %q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sc.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDecodeInvalidLimits(t *testing.T) {
	for _, tc := range []struct {
		field, value, want string
		decodeError        bool
	}{
		{"max_duration", "0s", "max_duration must be positive", false},
		{"max_duration", "-1s", "max_duration must be positive", false},
		{"max_input_events", "0", "max_input_events must be positive", false},
		{"max_published_events", "0", "max_published_events must be positive", false},
		{"max_input_events", "-1", "cannot unmarshal", true},
		{"max_published_events", "-1", "cannot unmarshal", true},
		{"max_input_events", "18446744073709551616", "event count must be an unsigned integer", true},
		{"max_published_events", "18446744073709551616", "event count must be an unsigned integer", true},
		{"max_input_events", "10.5", "event count must be an unsigned integer", true},
		{"max_published_events", "10.5", "event count must be an unsigned integer", true},
	} {
		t.Run(tc.field+"="+tc.value, func(t *testing.T) {
			input := validScenario + "limits:\n  " + tc.field + ": " + tc.value + "\n"
			sc, err := Decode(strings.NewReader(input))
			if !tc.decodeError {
				if err != nil {
					t.Fatal(err)
				}
				_, err = sc.Validate()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestDecode(t *testing.T) {
	sc, err := Decode(strings.NewReader(validScenario))
	if err != nil {
		t.Fatal(err)
	}

	if sc.Version != CurrentVersion {
		t.Fatalf("unexpected version: %d", sc.Version)
	}

	if sc.Name != "unreliable-stream" {
		t.Fatalf("unexpected name: %s", sc.Name)
	}

	if sc.Description != "Test scenario" {
		t.Fatalf("unexpected description: %s", sc.Description)
	}

	if sc.Seed == nil || *sc.Seed != 0 {
		t.Fatal("expected explicit zero seed")
	}

	if sc.Source.Type != "jsonl" {
		t.Fatalf("unexpected source: %s", sc.Source.Type)
	}

	if sc.Source.Params["path"] != "examples/events.jsonl" {
		t.Fatal("unexpected source path")
	}

	if sc.Sink.Type != "stdout" {
		t.Fatalf("unexpected sink: %s", sc.Sink.Type)
	}

	if len(sc.Transforms) != 3 {
		t.Fatalf(
			"expected 3 transforms, got %d",
			len(sc.Transforms),
		)
	}

	expected := []string{"duplicate", "reorder", "duplicate"}

	for i, transformer := range sc.Transforms {
		if transformer.Type != expected[i] {
			t.Fatalf(
				"unexpected transformer at index %d: %s",
				i, transformer.Type,
			)
		}
	}

	if sc.Transforms[0].Params["probability"] != 0.2 {
		t.Fatal("unexpected duplicate probability")
	}

	if sc.Transforms[1].Params["window"] != 5 {
		t.Fatal("unexpected reorder window")
	}
}

func TestDecodeWithoutSeed(t *testing.T) {
	sc, err := Decode(strings.NewReader(`
version: 1
name: test
`))
	if err != nil {
		t.Fatal(err)
	}

	if sc.Seed != nil {
		t.Fatal("expected omitted seed to be nil")
	}
}

func TestDecodeInvalid(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr string
	}{
		{
			name:    "empty document",
			input:   "",
			wantErr: "empty",
		},
		{
			name:    "comments only",
			input:   "# scenario",
			wantErr: "empty",
		},
		{
			name:    "null document",
			input:   "null",
			wantErr: "empty",
		},
		{
			name:    "invalid YAML",
			input:   "version: [",
			wantErr: "decode scenario",
		},
		{
			name:    "unknown field",
			input:   "version: 1\nunknown: true",
			wantErr: "field unknown",
		},
		{
			name:    "invalid version type",
			input:   "version: invalid",
			wantErr: "decode scenario",
		},
		{
			name:    "duplicate field",
			input:   "version: 1\nversion: 2",
			wantErr: "decode scenario",
		},
		{
			name:    "multiple documents",
			input:   "version: 1\n---\nversion: 1",
			wantErr: "multiple YAML documents",
		},
		{
			name:    "invalid trailing document",
			input:   "version: 1\n---\nversion: [",
			wantErr: "decode trailing document",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc, err := Decode(strings.NewReader(tt.input))

			if err == nil {
				t.Fatal("expected an error")
			}

			if sc != nil {
				t.Fatal("expected nil scenario")
			}

			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scenario.yaml")

	err := os.WriteFile(
		path,
		[]byte(validScenario),
		0600,
	)
	if err != nil {
		t.Fatal(err)
	}

	sc, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}

	if sc.Name != "unreliable-stream" {
		t.Fatalf("unexpected name: %s", sc.Name)
	}
}

func TestLoadMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.yaml")

	_, err := Load(path)
	if err == nil {
		t.Fatal("expected an error")
	}

	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadInvalidFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "invalid.yaml")

	if err := os.WriteFile(
		path,
		[]byte("version: ["),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	_, err := Load(path)
	if err == nil {
		t.Fatal("expected an error")
	}

	if !strings.Contains(err.Error(), "load scenario") {
		t.Fatalf("unexpected error: %v", err)
	}
}
