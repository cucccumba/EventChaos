package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
		err := runCLI(context.Background(), args, io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "invalid JSON at line 2") {
			t.Fatalf("unexpected execution error: %v", err)
		}
		got := readExecutionReport(t, path)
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
		ctx     context.Context
		wantErr error
		status  report.Status
		code    string
	}{
		{canceled, context.Canceled, report.StatusCanceled, "context_canceled"},
		{expired, context.DeadlineExceeded, report.StatusTimeout, "deadline_exceeded"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "report.json")
			err := runCLI(tc.ctx, []string{"run", "unused.yaml", "--report", path}, io.Discard, io.Discard)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %v, want %v", err, tc.wantErr)
			}
			got := readExecutionReport(t, path)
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
