package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
