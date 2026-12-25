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
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/proxy"
	"github.com/cucccumba/eventchaos/internal/runner"
)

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

func writeMetricsJSON(t *testing.T, result runner.Result) reportJSON {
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

func TestMatchingMetricsJSON(t *testing.T) {
	check := func(t *testing.T, got map[string]any, conditional bool, matched, skipped float64) {
		t.Helper()
		if got["conditional"] != conditional || got["matched_events"] != matched || got["skipped_events"] != skipped {
			t.Errorf("transformer %v, want conditional=%t, matched_events=%v, skipped_events=%v", got, conditional, matched, skipped)
		}
	}

	t.Run("MATCH-METRICS-09 streaming", func(t *testing.T) {
		got := writeMetricsJSON(t, runner.Result{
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
		got := writeMetricsJSON(t, runner.Result{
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

func transformerMetricsJSON(t *testing.T, stats engine.TransformerStats) map[string]any {
	t.Helper()
	result := runner.Result{
		Mode:  runner.ModeStreaming,
		Stats: engine.Stats{Transformers: []engine.TransformerStats{stats}},
	}
	decoded := writeMetricsJSON(t, result)
	if len(decoded.Stats.Transformers) != 1 {
		t.Fatalf("unexpected transformers: %v", decoded.Stats.Transformers)
	}
	return decoded.Stats.Transformers[0]
}

func TestScheduleMetricsJSON(t *testing.T) {
	tests := []struct {
		name             string
		stats            engine.TransformerStats
		enabled          bool
		state            string
		allowed, skipped float64
	}{
		{
			name:  "without schedule",
			stats: engine.TransformerStats{Name: "drop"},
		},
		{
			name: "pending",
			stats: engine.TransformerStats{
				Name: "drop", Scheduled: true, ScheduleState: "pending",
				ScheduleSkippedEvents: 10,
			},
			enabled: true, state: "pending", skipped: 10,
		},
		{
			name: "active",
			stats: engine.TransformerStats{
				Name: "duplicate", Scheduled: true, ScheduleState: "active",
				ScheduleAllowedEvents: 15, ScheduleSkippedEvents: 5,
			},
			enabled: true, state: "active", allowed: 15, skipped: 5,
		},
		{
			name: "expired",
			stats: engine.TransformerStats{
				Name: "reorder", Scheduled: true, ScheduleState: "expired",
				ScheduleAllowedEvents: 50, ScheduleSkippedEvents: 150,
			},
			enabled: true, state: "expired", allowed: 50, skipped: 150,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := transformerMetricsJSON(t, tt.stats)
			if got["scheduled"] != tt.enabled || got["schedule_state"] != tt.state ||
				got["schedule_allowed_events"] != tt.allowed || got["schedule_skipped_events"] != tt.skipped {
				t.Errorf("unexpected schedule metrics: %v", got)
			}
		})
	}
}

func TestScheduleAndMatchingMetricsJSON(t *testing.T) {
	got := transformerMetricsJSON(t, engine.TransformerStats{
		Name: "drop", Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 50, ScheduleSkippedEvents: 150,
		Conditional: true, MatchedEvents: 30, SkippedEvents: 20,
		InputEvents: 30, OutputEvents: 0,
	})
	want := map[string]any{
		"scheduled":               true,
		"schedule_state":          "expired",
		"schedule_allowed_events": float64(50),
		"schedule_skipped_events": float64(150),
		"conditional":             true,
		"matched_events":          float64(30),
		"skipped_events":          float64(20),
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("%s = %v, want %v", key, got[key], value)
		}
	}
}

func checkProxyScheduleJSON(t *testing.T, up, down []engine.TransformerStats) {
	t.Helper()
	got := writeMetricsJSON(t, runner.Result{
		Mode: runner.ModeProxy,
		ProxyStats: &proxy.Stats{
			DownstreamToUpstream: proxy.DirectionStats{Stats: engine.Stats{Transformers: up}},
			UpstreamToDownstream: proxy.DirectionStats{Stats: engine.Stats{Transformers: down}},
		},
	})
	for _, dir := range []struct {
		name string
		got  []map[string]any
		want []engine.TransformerStats
	}{
		{"downstream_to_upstream", got.Proxy.Requests.Transformers, up},
		{"upstream_to_downstream", got.Proxy.Responses.Transformers, down},
	} {
		if len(dir.got) != len(dir.want) {
			t.Fatalf("%s: got %d transformers, want %d", dir.name, len(dir.got), len(dir.want))
		}
		for i, tr := range dir.want {
			want := map[string]any{
				"name":                    tr.Name,
				"scheduled":               tr.Scheduled,
				"schedule_state":          tr.ScheduleState,
				"schedule_allowed_events": float64(tr.ScheduleAllowedEvents),
				"schedule_skipped_events": float64(tr.ScheduleSkippedEvents),
				"conditional":             tr.Conditional,
				"matched_events":          float64(tr.MatchedEvents),
				"skipped_events":          float64(tr.SkippedEvents),
			}
			for key, value := range want {
				if actual := dir.got[i][key]; actual != value {
					t.Errorf("%s[%d].%s = %v, want %v", dir.name, i, key, actual, value)
				}
			}
		}
	}
}

func TestProxyScheduleMetricsJSON(t *testing.T) {
	up := []engine.TransformerStats{{
		Name: "drop", InputEvents: 10, OutputEvents: 5,
		Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 10, ScheduleSkippedEvents: 90,
		TransformerMetrics: metrics.TransformerMetrics{RemovedEvents: 5},
	}}
	down := []engine.TransformerStats{{
		Name: "duplicate", InputEvents: 25, OutputEvents: 35,
		Scheduled: true, ScheduleState: "active",
		ScheduleAllowedEvents: 25, ScheduleSkippedEvents: 5,
		TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 10},
	}}
	checkProxyScheduleJSON(t, up, down)
}

func TestProxyMixedScheduleMetricsJSON(t *testing.T) {
	up := []engine.TransformerStats{
		{
			Name: "drop", Scheduled: true, ScheduleState: "expired",
			ScheduleAllowedEvents: 10, ScheduleSkippedEvents: 90,
		},
		{Name: "duplicate"},
	}
	down := []engine.TransformerStats{
		{Name: "reorder"},
		{
			Name: "drop", Conditional: true, Scheduled: true,
			ScheduleState: "pending", ScheduleSkippedEvents: 100,
		},
	}
	checkProxyScheduleJSON(t, up, down)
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
