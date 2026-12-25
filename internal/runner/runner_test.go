package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func writeEvents(
	t *testing.T,
	content string,
) string {
	t.Helper()

	path := filepath.Join(
		t.TempDir(),
		"events.jsonl",
	)

	if err := os.WriteFile(
		path,
		[]byte(content),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	return path
}

func testScenario(path string) *scenario.Scenario {
	return &scenario.Scenario{
		Version: scenario.CurrentVersion,
		Name:    "test-scenario",
		Source: scenario.ComponentConfig{
			Type: "jsonl",
			Params: map[string]any{
				"path": path,
			},
		},
		Sink: scenario.ComponentConfig{
			Type: "stdout",
		},
	}
}

func TestRun(t *testing.T) {
	path := writeEvents(
		t,
		"{\"id\":1}\n{\"id\":2}\n",
	)

	definition := testScenario(path)

	definition.Transforms = []scenario.ComponentConfig{
		{
			Type: "duplicate",
			Params: map[string]any{
				"probability": 1,
			},
		},
	}

	var output bytes.Buffer

	result, err := Run(
		context.Background(),
		definition,
		&output,
	)
	if err != nil {
		t.Fatal(err)
	}

	if result.ScenarioName != "test-scenario" {
		t.Fatalf(
			"unexpected scenario name: %s",
			result.ScenarioName,
		)
	}

	if result.Seed != scenario.DefaultSeed {
		t.Fatalf(
			"unexpected seed: %d",
			result.Seed,
		)
	}

	if result.Stats.InputEvents != 2 {
		t.Fatal("expected 2 input events")
	}

	if result.Stats.PublishedEvents != 4 {
		t.Fatal("expected 4 published events")
	}

	expected := "{\"id\":1}\n" +
		"{\"id\":1}\n" +
		"{\"id\":2}\n" +
		"{\"id\":2}\n"

	if output.String() != expected {
		t.Fatalf(
			"unexpected output: %q",
			output.String(),
		)
	}

	if len(result.Stats.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	if result.Stats.Transformers[0].AddedEvents != 2 {
		t.Fatal("expected two added events")
	}

	if result.Mode != ModeStreaming {
		t.Fatal("unexpected execution mode")
	}

	if result.ProxyStats != nil {
		t.Fatal("unexpected proxy statistics")
	}
}

func TestRunFile(t *testing.T) {
	eventsPath := writeEvents(
		t,
		"{\"id\":1}\n{\"id\":2}\n",
	)

	content := fmt.Sprintf(`
version: 1
name: yaml-scenario
seed: 123

source:
  type: jsonl
  path: %q

transforms:
  - type: duplicate
    probability: 1
  - type: drop
    probability: 0

sink:
  type: stdout
`, eventsPath)

	path := filepath.Join(
		t.TempDir(),
		"scenario.yaml",
	)

	if err := os.WriteFile(
		path,
		[]byte(content),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	var output bytes.Buffer

	result, err := RunFile(
		context.Background(),
		path,
		&output,
	)
	if err != nil {
		t.Fatal(err)
	}

	if result.ScenarioName != "yaml-scenario" {
		t.Fatal("unexpected scenario name")
	}

	if result.Seed != 123 {
		t.Fatal("unexpected seed")
	}

	if result.Stats.InputEvents != 2 {
		t.Fatal("expected two input events")
	}

	if result.Stats.PublishedEvents != 4 {
		t.Fatal("expected four published events")
	}

	if len(result.Stats.Transformers) != 2 {
		t.Fatal("expected two transformers")
	}
}

func runStreamingYAML(t *testing.T, input, transforms string) (Result, string, error) {
	t.Helper()
	events := writeEvents(t, input)
	content := fmt.Sprintf(`version: 1
name: matching
seed: 42
source: {type: jsonl, path: %q}
transforms:
%s
sink: {type: stdout}
`, events, transforms)
	path := filepath.Join(filepath.Dir(events), "scenario.yaml")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	result, err := RunFile(t.Context(), path, &output)
	return result, output.String(), err
}

func TestRunFileMatching(t *testing.T) {
	const duplicateNotifications = `  - type: duplicate
    probability: 1.0
    when:
      type: payload
      matcher:
        type: json
        match:
          - path: $.type
            expected: notification`

	for _, tc := range []struct {
		name, input, transforms, output string
		want                            []engine.TransformerStats
	}{
		{
			name: "equivalent JSON numbers",
			input: `{"x":1}
{"x":1.0}
{"x":1e0}
`,
			transforms: `  - type: drop
    probability: 1
    when:
      type: payload
      matcher:
        type: json
        match:
          - path: $.x
            expected: 1.0`,
			want: []engine.TransformerStats{{
				Name: "drop", Conditional: true, MatchedEvents: 3,
				InputEvents: 3, TransformerMetrics: metrics.TransformerMetrics{RemovedEvents: 3},
			}},
		},
		{
			name: "preserve nested YAML numbers",
			input: `{"x":[9007199254740993,18446744073709551617,{"n":1.00000000000000001},"1"]}
{"x":[9007199254740992,18446744073709551616,{"n":1},"1"]}
`,
			transforms: `  - type: drop
    probability: 1
    when:
      type: payload
      matcher:
        type: json
        match:
          - path: $.x
            expected: [9007199254740993.0, 18446744073709551617, {n: 1.00000000000000001}, "1"]`,
			output: `{"x":[9007199254740992,18446744073709551616,{"n":1},"1"]}
`,
			want: []engine.TransformerStats{{
				Name: "drop", Conditional: true, MatchedEvents: 1, SkippedEvents: 1,
				InputEvents: 1, TransformerMetrics: metrics.TransformerMetrics{RemovedEvents: 1},
			}},
		},
		{
			name: "MATCH-INTEGRATION-01 conditional duplicate",
			input: `{"type":"subscribe","id":1}
{"type":"notification","id":2}
{"type":"ack","id":3}
{"type":"notification","id":4}
`,
			transforms: duplicateNotifications,
			output: `{"type":"subscribe","id":1}
{"type":"notification","id":2}
{"type":"notification","id":2}
{"type":"ack","id":3}
{"type":"notification","id":4}
{"type":"notification","id":4}
`,
			want: []engine.TransformerStats{{
				Name: "duplicate", Conditional: true, MatchedEvents: 2, SkippedEvents: 2,
				InputEvents: 2, OutputEvents: 4, TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 2},
			}},
		},
		{
			name: "MATCH-INTEGRATION-02 logical composition",
			input: `{"type":"notification","priority":"low"}
{"type":"notification","priority":"high"}
{"type":"update","priority":"low"}
{"type":"update","priority":"high"}
{"type":"ack","priority":"low"}
{"type":"heartbeat","priority":"low"}
`,
			transforms: `  - type: drop
    probability: 1.0
    when:
      type: and
      matchers:
        - type: or
          matchers:
            - type: payload
              matcher: {type: json, match: [{path: $.type, expected: notification}]}
            - type: payload
              matcher: {type: json, match: [{path: $.type, expected: update}]}
        - type: not
          matcher:
            type: payload
            matcher: {type: json, match: [{path: $.priority, expected: high}]}`,
			output: `{"type":"notification","priority":"high"}
{"type":"update","priority":"high"}
{"type":"ack","priority":"low"}
{"type":"heartbeat","priority":"low"}
`,
			want: []engine.TransformerStats{{
				Name: "drop", Conditional: true, MatchedEvents: 2, SkippedEvents: 4,
				InputEvents: 2, TransformerMetrics: metrics.TransformerMetrics{RemovedEvents: 2},
			}},
		},
		{
			name: "MATCH-INTEGRATION-03 multiple conditional transformers",
			input: `{"type":"notification"}
{"type":"error"}
{"type":"ack"}
`,
			transforms: `  - type: duplicate
    probability: 1.0
    when:
      type: payload
      matcher: {type: contains, expected: notification}
  - type: drop
    probability: 1.0
    when:
      type: payload
      matcher: {type: contains, expected: error}`,
			output: `{"type":"notification"}
{"type":"notification"}
{"type":"ack"}
`,
			want: []engine.TransformerStats{
				{
					Name: "duplicate", Conditional: true, MatchedEvents: 1, SkippedEvents: 2,
					InputEvents: 1, OutputEvents: 2, TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 1},
				},
				{
					Name: "drop", Conditional: true, MatchedEvents: 1, SkippedEvents: 3,
					InputEvents: 1, TransformerMetrics: metrics.TransformerMetrics{RemovedEvents: 1},
				},
			},
		},
		{
			// Captured from 9606d3a before pipeline matching was introduced.
			name: "MATCH-INTEGRATION-05 backward compatibility",
			input: `{"id":1}
{"id":2}
{"id":3}
{"id":4}
{"id":5}
{"id":6}
`,
			transforms: `  - type: duplicate
    probability: 0.5`,
			output: `{"id":1}
{"id":2}
{"id":3}
{"id":4}
{"id":4}
{"id":5}
{"id":6}
`,
			want: []engine.TransformerStats{{
				Name: "duplicate", InputEvents: 6, OutputEvents: 7,
				TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 1},
			}},
		},
		{
			name: "MATCH-INTEGRATION-06 missing JSON path",
			input: `{"status":"connected"}
`,
			transforms: duplicateNotifications,
			output: `{"status":"connected"}
`,
			want: []engine.TransformerStats{{
				Name: "duplicate", Conditional: true, SkippedEvents: 1,
			}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, output, err := runStreamingYAML(t, tc.input, tc.transforms)
			if err != nil {
				t.Fatal(err)
			}
			if output != tc.output {
				t.Errorf("output %q, want %q", output, tc.output)
			}
			stats := result.Stats
			inputs := uint64(strings.Count(tc.input, "\n"))
			published := uint64(strings.Count(tc.output, "\n"))
			if result.Seed != 42 || stats.InputEvents != inputs || stats.PublishedEvents != published {
				t.Errorf("seed/input/published = %d/%d/%d, want 42/%d/%d",
					result.Seed, stats.InputEvents, stats.PublishedEvents, inputs, published)
			}
			if !slices.Equal(stats.Transformers, tc.want) {
				t.Errorf("transformers %+v, want %+v", stats.Transformers, tc.want)
			}
		})
	}
}

// MATCH-INTEGRATION-04
func TestRunFileInvalidWhen(t *testing.T) {
	for _, tc := range []struct{ name, when, want string }{
		{"null", "null", "when must be a mapping"},
		{"empty", "{}", "unsupported event matcher type"},
		{"unknown type", "{type: unknown}", "unsupported event matcher type"},
		{"invalid regex", `{type: payload, matcher: {type: regex, pattern: '['}}`, "invalid regex pattern"},
		{"invalid JSONPath", `{type: payload, matcher: {type: json, match: [{path: '$.events[', expected: true}]}}`, "invalid JSON condition path"},
		{"empty and", "{type: and, matchers: []}", "matchers must not be empty"},
		{"missing not child", "{type: not}", "matcher is required"},
		{"unknown parameter", "{type: payload, matcher: {type: exact, expected: ok, extra: true}}", "unknown parameters: extra"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, output, err := runStreamingYAML(t, "{\"id\":1}\n", `  - type: duplicate
    probability: 1
    when: `+tc.when)
			if err == nil || !strings.Contains(err.Error(), "validate scenario: transforms: [0]") ||
				!strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want validation error containing %q", err, tc.want)
			}
			if output != "" || result.Stats.InputEvents != 0 || result.Stats.PublishedEvents != 0 {
				t.Fatalf("invalid scenario processed events: output %q, stats %+v", output, result.Stats)
			}
		})
	}
}

func TestRunWithoutTransforms(t *testing.T) {
	content := "{\"id\":1}\n{\"id\":2}\n"

	definition := testScenario(
		writeEvents(t, content),
	)

	var output bytes.Buffer

	result, err := Run(
		context.Background(),
		definition,
		&output,
	)
	if err != nil {
		t.Fatal(err)
	}

	if result.Stats.InputEvents != 2 {
		t.Fatal("expected two input events")
	}

	if result.Stats.PublishedEvents != 2 {
		t.Fatal("expected two published events")
	}

	if output.String() != content {
		t.Fatal("events were unexpectedly modified")
	}
}

func TestRunPartialStats(t *testing.T) {
	path := writeEvents(
		t,
		"{\"id\":1}\ninvalid-json\n",
	)

	var output bytes.Buffer

	result, err := Run(
		context.Background(),
		testScenario(path),
		&output,
	)

	if err == nil {
		t.Fatal("expected execution error")
	}

	if !strings.Contains(
		err.Error(),
		"invalid JSON at line 2",
	) {
		t.Fatalf("unexpected error: %v", err)
	}

	if result.Stats.InputEvents != 1 {
		t.Fatal("expected one input event")
	}

	if result.Stats.PublishedEvents != 1 {
		t.Fatal("expected one published event")
	}

	if output.String() != "{\"id\":1}\n" {
		t.Fatal("unexpected partial output")
	}
}

func TestRunDeterministic(t *testing.T) {
	var input strings.Builder

	for i := 0; i < 128; i++ {
		fmt.Fprintf(
			&input,
			"{\"id\":%d}\n",
			i,
		)
	}

	definition := testScenario(
		writeEvents(t, input.String()),
	)

	definition.Transforms = []scenario.ComponentConfig{
		{
			Type: "duplicate",
			Params: map[string]any{
				"probability": 0.5,
			},
		},
		{
			Type: "drop",
			Params: map[string]any{
				"probability": 0.1,
			},
		},
		{
			Type: "reorder",
			Params: map[string]any{
				"window": 5,
			},
		},
	}

	var first bytes.Buffer
	var second bytes.Buffer

	ctx := context.Background()

	a, err := Run(ctx, definition, &first)
	if err != nil {
		t.Fatal(err)
	}

	b, err := Run(ctx, definition, &second)
	if err != nil {
		t.Fatal(err)
	}

	if first.String() != second.String() {
		t.Fatal("execution is not deterministic")
	}

	if a.Stats.PublishedEvents != b.Stats.PublishedEvents {
		t.Fatal("published event counts differ")
	}
}

func TestRunCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	cancel()

	var output bytes.Buffer

	_, err := Run(
		ctx,
		testScenario("events.jsonl"),
		&output,
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}

	if output.Len() != 0 {
		t.Fatal("unexpected output")
	}
}

type failingWriter struct {
	err error
}

type writerFunc func([]byte) (int, error)

func (write writerFunc) Write(p []byte) (int, error) {
	return write(p)
}

func (w failingWriter) Write(
	_ []byte,
) (int, error) {
	return 0, w.err
}

func TestRunPublishError(t *testing.T) {
	path := writeEvents(
		t,
		"{\"id\":1}\n",
	)

	expectedErr := errors.New("write failed")

	result, err := Run(
		context.Background(),
		testScenario(path),
		failingWriter{err: expectedErr},
	)

	if !errors.Is(err, expectedErr) {
		t.Fatalf("unexpected error: %v", err)
	}

	if result.Stats.InputEvents != 1 {
		t.Fatal("expected one input event")
	}

	if result.Stats.PublishedEvents != 0 {
		t.Fatal("expected zero published events")
	}
}

func TestRunFileErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scenario.yaml")
	_, err := RunFile(context.Background(), path, io.Discard)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing scenario: got %v", err)
	}

	if err := os.WriteFile(path, []byte("name: ["), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = RunFile(context.Background(), path, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "decode scenario") {
		t.Fatalf("invalid YAML: got %v", err)
	}
}

func TestRunInvalidScenario(t *testing.T) {
	unsupported := testScenario("events.jsonl")
	unsupported.Version = scenario.CurrentVersion + 1
	for _, tc := range []struct {
		name       string
		definition *scenario.Scenario
		want       string
	}{
		{"nil", nil, "scenario is nil"},
		{"version", unsupported, "unsupported scenario version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Run(context.Background(), tc.definition, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestRunMissingSource(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.jsonl")
	_, err := Run(context.Background(), testScenario(path), io.Discard)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing source: got %v", err)
	}
}

func TestExecuteErrors(t *testing.T) {
	ctx := context.Background()
	_, err := Execute(ctx, nil, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "validated scenario is nil") {
		t.Fatalf("nil configuration: got %v", err)
	}

	cfg, err := testScenario("events.jsonl").Validate()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Transforms = []scenario.TransformerStepConfig{{Transformer: nil}}
	_, err = Execute(ctx, cfg, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "build transformer 0") {
		t.Fatalf("invalid transformer: got %v", err)
	}

	ctx, cancel := context.WithCancel(ctx)
	cancel()
	result, err := Execute(ctx, cfg, io.Discard)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled execution: got %v", err)
	}
	if result.ScenarioName != cfg.Name || result.Seed != cfg.Seed {
		t.Fatalf("canceled execution lost scenario metadata: %+v", result)
	}
}

func TestRunClosesSourceOnFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		output io.Writer
		want   string
	}{
		{"sink initialization", nil, "stdout writer is required"},
		{"execution", io.Discard, "invalid JSON at line 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeEvents(t, "invalid-json\n")
			_, err := Run(context.Background(), testScenario(path), tc.output)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want error containing %q", err, tc.want)
			}
			// On Linux an open file can be removed, so check its descriptors too.
			if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
				for _, entry := range entries {
					target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
					if err == nil && target == path {
						t.Fatalf("source still open: %s", target)
					}
				}
			}
			if err := os.Remove(path); err != nil {
				t.Fatalf("remove source after failure: %v", err)
			}
		})
	}
}

func TestJoinCleanupError(t *testing.T) {
	runErr := errors.New("execution failed")
	closeErr := errors.New("cleanup failed")
	err := joinCleanupError(runErr, "source", closeErr)
	if !errors.Is(err, runErr) || !errors.Is(err, closeErr) || !strings.Contains(err.Error(), "close source") {
		t.Fatalf("unexpected combined error: %v", err)
	}
}

func TestRunLeavesExternalWriterOpen(t *testing.T) {
	output, err := os.CreateTemp(t.TempDir(), "output")
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()

	_, err = Run(context.Background(), testScenario(writeEvents(t, "{}\n")), output)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := output.WriteString("after run\n"); err != nil {
		t.Fatalf("write after Run: %v", err)
	}
}

func TestRunStreamingMaxDuration(t *testing.T) {
	definition := testScenario(writeEvents(t, "{}\n"))
	maxDuration := time.Second
	definition.Limits.MaxDuration = &maxDuration
	definition.Transforms = []scenario.ComponentConfig{
		{
			Type: "sync_delay",
			Params: map[string]any{
				"probability": 1,
				"min_delay":   "2s",
				"max_delay":   "2s",
			},
		},
	}

	synctest.Test(t, func(t *testing.T) {
		result, err := Run(context.Background(), definition, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if result.Mode != ModeStreaming {
			t.Fatalf("mode = %q, want %q", result.Mode, ModeStreaming)
		}
		if result.Stats.TerminationReason != engine.MaxDuration {
			t.Fatalf("termination reason = %q, want %q", result.Stats.TerminationReason, engine.MaxDuration)
		}
		if result.TotalDuration != maxDuration || result.Stats.Duration != maxDuration || result.InitializationDuration != 0 {
			t.Fatalf("unexpected timing during processing: %+v", result)
		}
		if result.Stats.InputEvents != 1 || result.Stats.PublishedEvents != 0 {
			t.Fatalf("processed %d input events and published %d, want 1 input and 0 published",
				result.Stats.InputEvents, result.Stats.PublishedEvents)
		}
	})
}

func TestRunStreamingMaxDurationWhileWaitingForSink(t *testing.T) {
	definition := testScenario("unused.jsonl")
	maxDuration := 100 * time.Millisecond
	definition.Limits.MaxDuration = &maxDuration
	definition.Sink = scenario.ComponentConfig{
		Type: "websocket",
		Params: map[string]any{
			"listen_address": "127.0.0.1:0",
			"accept_timeout": "0s",
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, err := Run(ctx, definition, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if result.Stats.TerminationReason != engine.MaxDuration || result.Stats.InputEvents != 0 {
		t.Fatalf("unexpected stats while waiting for sink: %+v", result.Stats)
	}
	if result.InitializationDuration < maxDuration || result.TotalDuration < result.InitializationDuration || result.Stats.Duration != 0 {
		t.Fatalf("unexpected timing while waiting for sink: %+v", result)
	}
}

func TestRunStreamingPreservesEarlierWriteTimeout(t *testing.T) {
	definition := testScenario(writeEvents(t, "{}\n"))
	maxDuration := 2 * time.Second
	definition.Limits.MaxDuration = &maxDuration

	synctest.Test(t, func(t *testing.T) {
		writeTimeout := fmt.Errorf("write timeout: %w", context.DeadlineExceeded)
		output := writerFunc(func([]byte) (int, error) {
			ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, writeTimeout)
			defer cancel()
			<-ctx.Done()
			// Delay the error's return until after the scenario deadline.
			time.Sleep(maxDuration)
			return 0, context.Cause(ctx)
		})
		result, err := Run(t.Context(), definition, output)
		if !errors.Is(err, writeTimeout) {
			t.Fatalf("Run error = %v, want the original write timeout", err)
		}
		if result.Stats.TerminationReason == engine.MaxDuration {
			t.Fatalf("write timeout classified as %q", engine.MaxDuration)
		}
	})
}
