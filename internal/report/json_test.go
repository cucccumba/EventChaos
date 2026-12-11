package report

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/runner"
)

func TestWriteJSON(t *testing.T) {
	var output bytes.Buffer

	now := time.Now()

	expected := Build(
		runner.Result{
			ScenarioName: "test",
			Seed:         42,
		},
		nil,
		now,
		now,
	)

	if err := WriteJSON(&output, expected); err != nil {
		t.Fatal(err)
	}

	var actual ExecutionReport

	if err := json.Unmarshal(
		output.Bytes(),
		&actual,
	); err != nil {
		t.Fatal(err)
	}

	if actual.Scenario != "test" {
		t.Fatal("unexpected scenario")
	}

	if actual.Status != StatusSuccess {
		t.Fatal("unexpected status")
	}

	if !strings.Contains(
		output.String(),
		`"transformers": []`,
	) {
		t.Fatal("expected empty JSON array")
	}
}

func TestWriteJSONFile(t *testing.T) {
	path := filepath.Join(
		t.TempDir(),
		"report.json",
	)

	now := time.Now()

	report := Build(
		runner.Result{},
		nil,
		now,
		now,
	)

	if err := WriteJSONFile(path, report); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if !json.Valid(data) {
		t.Fatal("invalid JSON report")
	}
}

func TestWriteJSONFileDoesNotOverwrite(t *testing.T) {
	path := filepath.Join(
		t.TempDir(),
		"existing.json",
	)

	original := []byte("existing content")

	if err := os.WriteFile(
		path,
		original,
		0600,
	); err != nil {
		t.Fatal(err)
	}

	err := WriteJSONFile(
		path,
		ExecutionReport{},
	)

	if !errors.Is(err, os.ErrExist) {
		t.Fatalf("unexpected error: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, original) {
		t.Fatal("existing file was overwritten")
	}
}

func TestReportDoesNotExposeErrorDetails(t *testing.T) {
	now := time.Now()

	report := Build(
		runner.Result{},
		errors.New("token: sensitive-secret-value"),
		now,
		now,
	)

	var output bytes.Buffer

	if err := WriteJSON(&output, report); err != nil {
		t.Fatal(err)
	}

	if strings.Contains(
		output.String(),
		"sensitive-secret-value",
	) {
		t.Fatal("report exposed error details")
	}
}
