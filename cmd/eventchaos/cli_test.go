package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/report"
)

func writeScenarioFile(
	t *testing.T,
	content string,
) string {
	t.Helper()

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

	return path
}

func TestCLIHelp(t *testing.T) {
	for _, command := range []string{
		"help", "-h", "--help",
	} {
		t.Run(command, func(t *testing.T) {
			var output bytes.Buffer
			var diagnostics bytes.Buffer

			err := runCLI(
				context.Background(),
				[]string{command},
				&output,
				&diagnostics,
			)
			if err != nil {
				t.Fatal(err)
			}

			if !strings.Contains(
				output.String(),
				"Usage:",
			) {
				t.Fatal("expected usage information")
			}

			if diagnostics.Len() != 0 {
				t.Fatal("unexpected diagnostics")
			}
		})
	}
}

func TestCLIVersion(t *testing.T) {
	for _, command := range []string{
		"version", "--version",
	} {
		t.Run(command, func(t *testing.T) {
			var output bytes.Buffer
			var diagnostics bytes.Buffer

			err := runCLI(
				context.Background(),
				[]string{command},
				&output,
				&diagnostics,
			)
			if err != nil {
				t.Fatal(err)
			}

			expected := "EventChaos " + version + "\n"

			if output.String() != expected {
				t.Fatalf(
					"unexpected version: %q",
					output.String(),
				)
			}
		})
	}
}

func TestCLIInvalidArguments(t *testing.T) {
	tests := []struct {
		args    []string
		wantErr string
	}{
		{
			args:    []string{"unknown"},
			wantErr: "unknown command",
		},
		{
			args:    []string{"run"},
			wantErr: "usage:",
		},
		{
			args:    []string{"validate"},
			wantErr: "usage:",
		},
		{
			args: []string{
				"run", "a.yaml", "b.yaml",
			},
			wantErr: "usage:",
		},
		{
			args:    []string{"version", "extra"},
			wantErr: "usage:",
		},
		{
			args:    []string{"help", "extra"},
			wantErr: "usage:",
		},
	}

	for _, tt := range tests {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			var output bytes.Buffer
			var diagnostics bytes.Buffer

			err := runCLI(
				context.Background(),
				tt.args,
				&output,
				&diagnostics,
			)

			if err == nil {
				t.Fatal("expected an error")
			}

			if !strings.Contains(
				err.Error(),
				tt.wantErr,
			) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestCLIValidate(t *testing.T) {
	path := writeScenarioFile(t, `
version: 1
name: test-scenario
seed: 42

source:
  type: jsonl
  path: nonexistent.jsonl

transforms:
  - type: duplicate
    probability: 0.5

sink:
  type: stdout
`)

	var output bytes.Buffer
	var diagnostics bytes.Buffer

	err := runCLI(
		context.Background(),
		[]string{"validate", path},
		&output,
		&diagnostics,
	)
	if err != nil {
		t.Fatal(err)
	}

	if !strings.Contains(
		output.String(),
		`Scenario "test-scenario" is valid.`,
	) {
		t.Fatalf(
			"unexpected output: %s",
			output.String(),
		)
	}

	if diagnostics.Len() != 0 {
		t.Fatal("unexpected diagnostics")
	}
}

func TestCLIValidateInvalidScenario(t *testing.T) {
	path := writeScenarioFile(t, `
version: 999
name: invalid-scenario
`)

	var output bytes.Buffer
	var diagnostics bytes.Buffer

	err := runCLI(
		context.Background(),
		[]string{"validate", path},
		&output,
		&diagnostics,
	)

	if err == nil {
		t.Fatal("expected validation error")
	}

	if !strings.Contains(
		err.Error(),
		"unsupported scenario version",
	) {
		t.Fatalf("unexpected error: %v", err)
	}

	if output.Len() != 0 {
		t.Fatal("unexpected success output")
	}
}

func TestCLIRun(t *testing.T) {
	eventsPath := filepath.Join(
		t.TempDir(),
		"events.jsonl",
	)

	content := "{\"id\":1}\n{\"id\":2}\n"

	if err := os.WriteFile(
		eventsPath,
		[]byte(content),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	path := writeScenarioFile(t, fmt.Sprintf(`
version: 1
name: duplicate-test
seed: 42

source:
  type: jsonl
  path: %q

transforms:
  - type: duplicate
    probability: 1

sink:
  type: stdout
`, eventsPath))

	var output bytes.Buffer
	var diagnostics bytes.Buffer

	err := runCLI(
		context.Background(),
		[]string{"run", path},
		&output,
		&diagnostics,
	)
	if err != nil {
		t.Fatal(err)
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

	report := diagnostics.String()

	for _, value := range []string{
		"Scenario: duplicate-test",
		"Seed: 42",
		"Input: 2",
		"Published: 4",
		"Total duration: ",
		"Processing duration: ",
		"Termination: source_exhausted",
		"[0] duplicate:",
	} {
		if !strings.Contains(report, value) {
			t.Fatalf(
				"missing report field %q",
				value,
			)
		}
	}
}

func TestCLIRunWithReport(t *testing.T) {
	dir := t.TempDir()

	eventsPath := filepath.Join(dir, "events.jsonl")
	reportPath := filepath.Join(dir, "report.json")

	if err := os.WriteFile(
		eventsPath,
		[]byte("{\"id\":1}\n{\"id\":2}\n"),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	scenarioPath := writeScenarioFile(
		t,
		fmt.Sprintf(`
version: 1
name: report-test
seed: 0

source:
  type: jsonl
  path: %q

transforms:
  - type: duplicate
    probability: 1

sink:
  type: stdout
`, eventsPath),
	)

	var output bytes.Buffer
	var diagnostics bytes.Buffer

	err := runCLI(
		context.Background(),
		[]string{
			"run",
			scenarioPath,
			"--report",
			reportPath,
		},
		&output,
		&diagnostics,
	)
	if err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatal(err)
	}

	var executionReport report.ExecutionReport

	if err := json.Unmarshal(
		data,
		&executionReport,
	); err != nil {
		t.Fatal(err)
	}

	if executionReport.Status != report.StatusSuccess {
		t.Fatal("expected successful execution")
	}
	if executionReport.TerminationReason != "source_exhausted" {
		t.Errorf("termination reason = %q, want source_exhausted", executionReport.TerminationReason)
	}

	if executionReport.Stats.InputEvents != 2 {
		t.Fatal("expected two input events")
	}

	if executionReport.Stats.PublishedEvents != 4 {
		t.Fatal("expected four published events")
	}

	if executionReport.Seed == nil ||
		*executionReport.Seed != 0 {
		t.Fatal("expected zero seed")
	}

	if strings.Count(output.String(), "\n") != 4 {
		t.Fatal("unexpected event output")
	}
}

func runSuccessfulScenario(t *testing.T, ctx context.Context, scenario string, stdout io.Writer, wantReason string) report.ExecutionReport {
	t.Helper()
	path := filepath.Join(t.TempDir(), "report.json")
	args := []string{"run", writeScenarioFile(t, scenario), "--report", path}
	var diagnostics bytes.Buffer
	if err := runCLI(ctx, args, stdout, &diagnostics); err != nil {
		t.Fatal(err)
	}
	got := readExecutionReport(t, path)
	if got.Stats != nil && !strings.Contains(diagnostics.String(), "Termination: "+wantReason+"\n") {
		t.Errorf("expected termination %q in %s", wantReason, diagnostics.String())
	}
	if got.Status != report.StatusSuccess || got.Error != nil {
		t.Fatalf("expected successful execution, got status %q and error %+v", got.Status, got.Error)
	}
	if got.TerminationReason != wantReason {
		t.Errorf("termination reason = %q, want %q", got.TerminationReason, wantReason)
	}
	return got
}

func TestCLIRunWithEventLimits(t *testing.T) {
	source := filepath.Join(t.TempDir(), "events.jsonl")
	if err := os.WriteFile(source, []byte("{\"id\":1}\n{\"id\":2}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name          string
		limits        string
		wantInput     uint64
		wantPublished uint64
		wantReason    string
	}{
		{name: "unlimited", wantInput: 2, wantPublished: 4, wantReason: "source_exhausted"},
		{name: "input limit", limits: "limits: {max_input_events: 1}", wantInput: 1, wantPublished: 2, wantReason: "max_input_events"},
		{name: "published limit", limits: "limits: {max_published_events: 1}", wantInput: 1, wantPublished: 1, wantReason: "max_published_events"},
		{name: "combined limits", limits: "limits: {max_input_events: 1, max_published_events: 1}", wantInput: 1, wantPublished: 1, wantReason: "max_published_events"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scenario := fmt.Sprintf(`version: 1
name: event-limits-test
seed: 42
%s
source: {type: jsonl, path: %q}
transforms:
  - {type: duplicate, probability: 1}
sink: {type: stdout}
`, tt.limits, source)
			var output bytes.Buffer
			got := runSuccessfulScenario(t, context.Background(), scenario, &output, tt.wantReason)
			if got.Stats.InputEvents != tt.wantInput || got.Stats.PublishedEvents != tt.wantPublished {
				t.Errorf("input/published = %d/%d, want %d/%d", got.Stats.InputEvents, got.Stats.PublishedEvents, tt.wantInput, tt.wantPublished)
			}
			if lines := strings.Count(output.String(), "\n"); uint64(lines) != tt.wantPublished {
				t.Errorf("stdout lines = %d, want %d", lines, tt.wantPublished)
			}
		})
	}
}

func TestCLIRunWithReorderAndLimits(t *testing.T) {
	source := filepath.Join(t.TempDir(), "events.jsonl")
	if err := os.WriteFile(source, []byte("{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	scenario := fmt.Sprintf(`version: 1
name: bounded-reorder
seed: 42
limits: {max_input_events: 2, max_published_events: 1}
source: {type: jsonl, path: %q}
transforms:
  - {type: reorder, window: 5}
sink: {type: stdout}
`, source)
	var output bytes.Buffer
	got := runSuccessfulScenario(t, context.Background(), scenario, &output, "max_published_events")
	if got.Stats.InputEvents != 2 || got.Stats.PublishedEvents != 1 {
		t.Errorf("input/published = %d/%d, want 2/1", got.Stats.InputEvents, got.Stats.PublishedEvents)
	}
	if len(got.Stats.Transformers) != 1 {
		t.Fatalf("got %d transformers, want 1", len(got.Stats.Transformers))
	}
	stage := got.Stats.Transformers[0]
	if stage.Name != "reorder" || stage.InputEvents != 2 || stage.OutputEvents != 2 || stage.BufferedEvents != 0 {
		t.Errorf("expected reorder to flush both buffered events, got %+v", stage)
	}
	switch output.String() {
	case "{\"id\":1}\n", "{\"id\":2}\n":
	default:
		t.Errorf("expected one of the first two events on stdout, got %q", output.String())
	}
}

func TestCLIStreamingDurationLimit(t *testing.T) {
	const scenario = `version: 1
name: duration-limit-test
seed: 42
limits: {max_duration: 100ms}
source: {type: jsonl, path: unused.jsonl}
sink:
  type: websocket
  listen_address: "127.0.0.1:0"
  accept_timeout: 0s
`
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got := runSuccessfulScenario(t, ctx, scenario, io.Discard, "max_duration")
	if got.Stats.InputEvents != 0 || got.Stats.PublishedEvents != 0 {
		t.Errorf("input/published = %d/%d, want 0/0", got.Stats.InputEvents, got.Stats.PublishedEvents)
	}
}

func TestCLIStreamingDurationDuringHandshake(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// Leave the WebSocket upgrade pending until the scenario deadline.
		select {
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	}))
	defer server.Close()
	defer cancel()

	scenario := fmt.Sprintf(`version: 1
name: check
limits: {max_duration: 150ms}
source: {type: websocket, url: %q}
sink: {type: stdout}
`, "ws"+strings.TrimPrefix(server.URL, "http")+"/")
	path := filepath.Join(t.TempDir(), "report.json")
	args := []string{"run", writeScenarioFile(t, scenario), "--report", path}
	var diagnostics bytes.Buffer
	if err := runCLI(ctx, args, io.Discard, &diagnostics); err != nil {
		t.Fatal(err)
	}
	text := diagnostics.String()
	if !strings.Contains(text, "Input: 0\nPublished: 0\n") ||
		!strings.Contains(text, "Processing duration: 0s\nTermination: max_duration\n") {
		t.Fatalf("unexpected streaming report:\n%s", text)
	}
	_, after, _ := strings.Cut(text, "Total duration: ")
	line, _, _ := strings.Cut(after, "\n")
	total, err := time.ParseDuration(line)
	if err != nil || total < 150*time.Millisecond {
		t.Fatalf("unexpected total duration %q: %v", line, err)
	}
	got := readExecutionReport(t, path)
	if got.DurationMs != total.Milliseconds() || got.TerminationReason != "max_duration" || got.Status != report.StatusSuccess {
		t.Fatalf("inconsistent reports: %+v\n%s", got, text)
	}
}

func TestCLIProxyDurationLimit(t *testing.T) {
	const scenario = `version: 1
name: proxy-duration-limit-test
seed: 42
limits: {max_duration: 100ms}
proxy:
  type: websocket
  upstream: {url: "ws://127.0.0.1:9090/events"}
  downstream:
    listen_address: "127.0.0.1:0"
    accept_timeout: 3s
`
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got := runSuccessfulScenario(t, ctx, scenario, io.Discard, "max_duration")
	if got.Mode != "proxy" {
		t.Errorf("mode = %q, want proxy", got.Mode)
	}
}

func readExecutionReport(t *testing.T, path string) report.ExecutionReport {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var result report.ExecutionReport
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestCLIFailureReports(t *testing.T) {
	source := filepath.Join(t.TempDir(), "events.jsonl")
	scenario := fmt.Sprintf(`version: 1
name: failure-test
seed: 7
source: {type: jsonl, path: %q}
sink: {type: stdout}
transforms:
  - {type: duplicate, probability: 1}
  - {type: duplicate, probability: 1}
`, source)
	for _, tc := range []struct {
		name, definition, wantErr, wantScenario string
	}{
		{"invalid YAML", "name: [", "decode scenario", ""},
		{"validation failure", "version: 99", "unsupported scenario version", ""},
		{"missing source", scenario, "build source", "failure-test"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "report.json")
			args := []string{"run", writeScenarioFile(t, tc.definition), "--report", path}
			err := runCLI(context.Background(), args, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v, want %q", err, tc.wantErr)
			}
			got := readExecutionReport(t, path)
			if got.TerminationReason != "error" {
				t.Errorf("termination reason = %q, want error", got.TerminationReason)
			}
			if got.Status != report.StatusFailed || got.Error == nil || got.Error.Code != "execution_failed" || got.Scenario != tc.wantScenario {
				t.Fatalf("unexpected failure report: %+v", got)
			}
		})
	}

	t.Run("partial statistics", func(t *testing.T) {
		if err := os.WriteFile(source, []byte("{}\ninvalid\n"), 0600); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "report.json")
		args := []string{"run", writeScenarioFile(t, scenario), "--report", path}
		var diagnostics bytes.Buffer
		err := runCLI(context.Background(), args, io.Discard, &diagnostics)
		if err == nil || !strings.Contains(err.Error(), "invalid JSON at line 2") {
			t.Fatalf("unexpected execution error: %v", err)
		}
		if !strings.Contains(diagnostics.String(), "Termination: error\n") {
			t.Fatalf("unexpected failure report: %s", diagnostics.String())
		}
		got := readExecutionReport(t, path)
		if got.TerminationReason != "error" {
			t.Errorf("termination reason = %q, want error", got.TerminationReason)
		}
		if got.Status != report.StatusFailed || got.Stats.InputEvents != 1 || got.Stats.PublishedEvents != 4 || len(got.Stats.Transformers) != 2 {
			t.Fatalf("unexpected partial report: %+v", got)
		}
		for i, stage := range got.Stats.Transformers {
			if stage.Index != i || stage.Name != "duplicate" || stage.InputEvents != uint64(i+1) || stage.OutputEvents != 2*stage.InputEvents {
				t.Errorf("unexpected transformer at index %d: %+v", i, stage)
			}
		}
	})
}

func TestCLIContextReports(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, release := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer release()
	for _, tc := range []struct {
		ctx        context.Context
		wantErr    error
		status     report.Status
		code       string
		wantReason string
	}{
		{canceled, context.Canceled, report.StatusCanceled, "context_canceled", "canceled"},
		{expired, context.DeadlineExceeded, report.StatusTimeout, "deadline_exceeded", "timeout"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "report.json")
			err := runCLI(tc.ctx, []string{"run", "unused.yaml", "--report", path}, io.Discard, io.Discard)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %v, want %v", err, tc.wantErr)
			}
			got := readExecutionReport(t, path)
			if got.TerminationReason != tc.wantReason {
				t.Errorf("termination reason = %q, want %q", got.TerminationReason, tc.wantReason)
			}
			if got.Status != tc.status || got.Error == nil || got.Error.Code != tc.code {
				t.Fatalf("unexpected context report: %+v", got)
			}
		})
	}
}

func TestCLIReportWriteErrors(t *testing.T) {
	dir := t.TempDir()
	existing := filepath.Join(dir, "existing.json")
	if err := os.WriteFile(existing, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	scenario := writeScenarioFile(t, "version: 99")
	for _, tc := range []struct {
		path string
		want error
	}{
		{existing, os.ErrExist},
		{filepath.Join(dir, "missing", "report.json"), os.ErrNotExist},
	} {
		err := runCLI(context.Background(), []string{"run", scenario, "--report", tc.path}, io.Discard, io.Discard)
		if !errors.Is(err, tc.want) {
			t.Errorf("report path %q: got %v, want %v", tc.path, err, tc.want)
		}
	}
	data, err := os.ReadFile(existing)
	if err != nil || string(data) != "original" {
		t.Fatalf("existing report: got %q, err %v", data, err)
	}
}

func TestReportJSONWriterError(t *testing.T) {
	reader, writer := io.Pipe()
	reader.Close()
	defer writer.Close()
	err := report.WriteJSON(writer, report.ExecutionReport{})
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("got %v, want writer error", err)
	}
}

func TestRunReportArguments(t *testing.T) {
	const scenario = "scenario.yaml"
	const path = "report.json"
	for _, args := range [][]string{
		{scenario, "--report", path},
		{"--report", path, scenario},
		{scenario, "--report=" + path},
		{"--report=" + path, scenario},
	} {
		options, err := parseRunArgs(args)
		if err != nil || options != (runOptions{ScenarioPath: scenario, ReportPath: path}) {
			t.Errorf("%q: got %+v, err %v", args, options, err)
		}
	}
	for _, tc := range []struct {
		flags   []string
		wantErr string
	}{
		{[]string{"--report", path, "--report=other"}, "specified more than once"},
		{[]string{"--report=" + path, "--report", "other"}, "specified more than once"},
		{[]string{"--report"}, "requires a file path"},
		{[]string{"--report", "--unknown"}, "requires a file path"},
		{[]string{"--report="}, "report path is required"},
		{[]string{"--unknown"}, "unknown run option"},
	} {
		args := append([]string{"run", scenario}, tc.flags...)
		err := runCLI(context.Background(), args, io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%q: got %v, want %q", args, err, tc.wantErr)
		}
	}
}

func TestCLIReportFailureDoesNotExecuteScenario(t *testing.T) {
	dir := t.TempDir()
	eventsPath := filepath.Join(dir, "events.jsonl")
	if err := os.WriteFile(eventsPath, []byte("{\"id\":1}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	scenario := writeScenarioFile(t, fmt.Sprintf(`
version: 1
name: report-failure
source: {type: jsonl, path: %q}
sink: {type: stdout}
`, eventsPath))
	reportPath := filepath.Join(dir, "missing", "report.json")
	var output bytes.Buffer
	err := runCLI(context.Background(), []string{"run", scenario, "--report", reportPath}, &output, io.Discard)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("got %v, want missing report directory error", err)
	}
	if output.Len() != 0 {
		t.Fatalf("scenario published events despite report creation failure: %q", output.String())
	}
}
