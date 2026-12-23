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

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/proxy"
	"github.com/cucccumba/eventchaos/internal/runner"
)

func TestMatchingMetricsJSON(t *testing.T) {
	type statsJSON struct {
		Transformers []map[string]any `json:"transformers"`
	}
	type reportJSON struct {
		Stats statsJSON `json:"stats"`
		Proxy struct {
			Requests  statsJSON `json:"downstream_to_upstream"`
			Responses statsJSON `json:"upstream_to_downstream"`
		} `json:"proxy_stats"`
	}
	write := func(t *testing.T, result runner.Result) reportJSON {
		t.Helper()
		var buf bytes.Buffer
		now := time.Now()
		if err := WriteJSON(&buf, Build(result, nil, now, now)); err != nil {
			t.Fatal(err)
		}
		var got reportJSON
		if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	check := func(t *testing.T, got map[string]any, conditional bool, matched, skipped float64) {
		t.Helper()
		if got["conditional"] != conditional || got["matched_events"] != matched || got["skipped_events"] != skipped {
			t.Errorf("transformer %v, want conditional=%t, matched_events=%v, skipped_events=%v", got, conditional, matched, skipped)
		}
	}

	t.Run("MATCH-METRICS-09 streaming", func(t *testing.T) {
		got := write(t, runner.Result{
			Mode: runner.ModeStreaming,
			Stats: engine.Stats{Transformers: []engine.TransformerStats{
				{Name: "drop", Conditional: true, MatchedEvents: 3, SkippedEvents: 2},
				{Name: "duplicate"},
			}},
		})
		if len(got.Stats.Transformers) != 2 {
			t.Fatalf("unexpected transformers: %v", got.Stats.Transformers)
		}
		check(t, got.Stats.Transformers[0], true, 3, 2)
		check(t, got.Stats.Transformers[1], false, 0, 0)
	})

	t.Run("MATCH-METRICS-10 proxy", func(t *testing.T) {
		direction := func(matched, skipped uint64) proxy.DirectionStats {
			return proxy.DirectionStats{Stats: engine.Stats{Transformers: []engine.TransformerStats{
				{Name: "drop", Conditional: true, MatchedEvents: matched, SkippedEvents: skipped},
			}}}
		}
		got := write(t, runner.Result{
			Mode: runner.ModeProxy,
			ProxyStats: &proxy.Stats{
				DownstreamToUpstream: direction(1, 2),
				UpstreamToDownstream: direction(3, 4),
			},
		})
		if len(got.Proxy.Requests.Transformers) != 1 || len(got.Proxy.Responses.Transformers) != 1 {
			t.Fatalf("unexpected proxy stats: %+v", got.Proxy)
		}
		check(t, got.Proxy.Requests.Transformers[0], true, 1, 2)
		check(t, got.Proxy.Responses.Transformers[0], true, 3, 4)
	})
}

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
