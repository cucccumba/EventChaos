package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/cucccumba/eventchaos/internal/report"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func TestExampleScenarios(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}

	t.Chdir(root)

	paths, err := filepath.Glob(
		"examples/scenarios/*.yaml",
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(paths) == 0 {
		t.Fatal("no example scenarios found")
	}

	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			definition, err := scenario.Load(path)
			if err != nil {
				t.Fatal(err)
			}

			if _, err := definition.Validate(); err != nil {
				t.Fatal(err)
			}

			reportPath := filepath.Join(
				t.TempDir(),
				"report.json",
			)

			var output bytes.Buffer
			var diagnostics bytes.Buffer

			err = runCLI(
				context.Background(),
				[]string{
					"run",
					path,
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

			var result report.ExecutionReport

			if err := json.Unmarshal(
				data,
				&result,
			); err != nil {
				t.Fatal(err)
			}

			if result.Status != report.StatusSuccess {
				t.Fatalf(
					"unexpected status: %s",
					result.Status,
				)
			}

			if result.Scenario != definition.Name {
				t.Fatal("unexpected scenario name")
			}

			if result.Stats.InputEvents == 0 {
				t.Fatal("expected input events")
			}

			if len(result.Stats.Transformers) !=
				len(definition.Transforms) {
				t.Fatal("unexpected transformer count")
			}
		})
	}
}
