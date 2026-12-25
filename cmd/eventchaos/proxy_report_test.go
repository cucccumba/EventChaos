package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/proxy"
	"github.com/cucccumba/eventchaos/internal/runner"
)

type testCloseStatus int

func (s testCloseStatus) CloseCode() int { return int(s) }

// MATCH-METRICS-11
func TestPrintProxyReport(t *testing.T) {
	result := runner.Result{
		Mode: runner.ModeProxy, ScenarioName: "proxy-test", Seed: 42,
		ProxyStats: &proxy.Stats{
			Duration: 5 * time.Second, SessionStarted: true, SessionDuration: 3 * time.Second,
			DownstreamToUpstream: proxy.DirectionStats{
				Seed: 11,
				Stats: engine.Stats{
					InputEvents: 4, PublishedEvents: 4, Duration: time.Second,
					Transformers: []engine.TransformerStats{{
						Name: "drop", InputEvents: 1, OutputEvents: 1,
						Conditional: true, MatchedEvents: 1, SkippedEvents: 3,
					}},
				},
				DiscardedReadEvents: 1, DiscardedReadBytes: 16,
			},
			UpstreamToDownstream: proxy.DirectionStats{
				Seed: 22,
				Stats: engine.Stats{
					InputEvents: 3, PublishedEvents: 6, Duration: 2 * time.Second,
					Transformers: []engine.TransformerStats{{
						Name: "duplicate", InputEvents: 3, OutputEvents: 6,
						TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 3},
					}},
				},
				DiscardedReadEvents: 2, DiscardedReadBytes: 64,
			},
			Termination: proxy.Termination{
				Phase: proxy.PhaseSession, Reason: proxy.TerminationNormalClose,
				Direction: proxy.DownstreamToUpstream, Endpoint: proxy.EndpointDownstream,
				Operation: proxy.OperationRead, Transport: testCloseStatus(1000),
			},
		},
	}

	var output bytes.Buffer
	if err := printReport(&output, result, nil); err != nil {
		t.Fatal(err)
	}
	const want = `Scenario: proxy-test
Mode: proxy
Seed: 42
Input: 7
Published: 10
Duration: 5s
Session started: true
Session duration: 3s

Downstream -> Upstream:
Seed: 11
Input: 4
Published: 4
Duration: 1s
Discarded read events: 1
Discarded read bytes: 16
[0] drop: input=1, output=1, added=0, removed=0, buffered=0, reordered=0, delayed=0, apply_errors=0, flush_errors=0, conditional=true, matched=1, skipped=3

Upstream -> Downstream:
Seed: 22
Input: 3
Published: 6
Duration: 2s
Discarded read events: 2
Discarded read bytes: 64
[0] duplicate: input=3, output=6, added=3, removed=0, buffered=0, reordered=0, delayed=0, apply_errors=0, flush_errors=0, conditional=false, matched=0, skipped=0

Termination:
Phase: session
Reason: normal_close
Direction: downstream_to_upstream
Endpoint: downstream
Operation: read
Close code: 1000
`
	if got := output.String(); got != want {
		t.Fatalf("unexpected report:\ngot:\n%swant:\n%s", got, want)
	}
}

func proxyScheduleSections(t *testing.T, up, down engine.TransformerStats, wantSchedules int) (string, string) {
	t.Helper()
	direction := func(tr engine.TransformerStats) proxy.DirectionStats {
		return proxy.DirectionStats{Stats: engine.Stats{Transformers: []engine.TransformerStats{tr}}}
	}
	result := runner.Result{
		Mode: runner.ModeProxy,
		ProxyStats: &proxy.Stats{
			DownstreamToUpstream: direction(up),
			UpstreamToDownstream: direction(down),
		},
	}
	var output bytes.Buffer
	if err := printReport(&output, result, nil); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	if got := strings.Count(text, "schedule:"); got != wantSchedules {
		t.Fatalf("got %d schedule summaries, want %d:\n%s", got, wantSchedules, text)
	}
	_, directions, foundUp := strings.Cut(text, "\nDownstream -> Upstream:\n")
	requests, rest, foundDown := strings.Cut(directions, "\nUpstream -> Downstream:\n")
	responses, _, foundEnd := strings.Cut(rest, "\nTermination:\n")
	if !foundUp || !foundDown || !foundEnd {
		t.Fatalf("missing or misplaced proxy sections:\n%s", text)
	}
	return requests, responses
}

func TestProxyScheduleSummary(t *testing.T) {
	up := engine.TransformerStats{
		Name: "drop", InputEvents: 10, OutputEvents: 5,
		Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 10, ScheduleSkippedEvents: 90,
		TransformerMetrics: metrics.TransformerMetrics{RemovedEvents: 5},
	}
	down := engine.TransformerStats{
		Name: "duplicate", InputEvents: 25, OutputEvents: 35,
		Scheduled: true, ScheduleState: "active",
		ScheduleAllowedEvents: 25, ScheduleSkippedEvents: 5,
		TransformerMetrics: metrics.TransformerMetrics{AddedEvents: 10},
	}
	requests, responses := proxyScheduleSections(t, up, down, 2)
	for _, tt := range []struct {
		section  string
		prefix   string
		schedule string
	}{
		{requests, "[0] drop:", "    schedule: state=expired, allowed=10, skipped=90"},
		{responses, "[0] duplicate:", "    schedule: state=active, allowed=25, skipped=5"},
	} {
		lines := strings.Split(strings.TrimSuffix(tt.section, "\n"), "\n")
		n := len(lines)
		if n < 2 || !strings.HasPrefix(lines[n-2], tt.prefix) || lines[n-1] != tt.schedule {
			t.Errorf("expected %q followed by %q in section:\n%s", tt.prefix, tt.schedule, tt.section)
		}
	}
}

func TestProxyScheduleAndMatcherSummary(t *testing.T) {
	up := engine.TransformerStats{
		Name: "drop", InputEvents: 30, OutputEvents: 15,
		Conditional: true, MatchedEvents: 30, SkippedEvents: 20,
		Scheduled: true, ScheduleState: "expired",
		ScheduleAllowedEvents: 50, ScheduleSkippedEvents: 150,
	}
	down := engine.TransformerStats{Name: "duplicate"}
	requests, responses := proxyScheduleSections(t, up, down, 1)
	const want = "conditional=true, matched=30, skipped=20\n" +
		"    schedule: state=expired, allowed=50, skipped=150\n"
	if !strings.Contains(requests, "\n[0] drop:") || !strings.HasSuffix(requests, want) {
		t.Errorf("unexpected downstream to upstream summary:\n%s", requests)
	}
	if !strings.Contains(responses, "\n[0] duplicate:") ||
		!strings.HasSuffix(responses, "conditional=false, matched=0, skipped=0\n") {
		t.Errorf("unexpected upstream to downstream summary:\n%s", responses)
	}
}

func TestPrintProxyReportWithoutStats(t *testing.T) {
	var output bytes.Buffer
	result := runner.Result{Mode: runner.ModeProxy, ScenarioName: "startup-failure", Seed: 42}
	if err := printReport(&output, result, nil); err != nil {
		t.Fatal(err)
	}
	const want = "Scenario: startup-failure\nMode: proxy\nSeed: 42\nProxy statistics unavailable\n"
	if got := output.String(); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestPrintProxyReportWriterError(t *testing.T) {
	reader, writer := io.Pipe()
	reader.Close()
	defer writer.Close()

	err := printProxyReport(writer, runner.Result{})
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("got %v, want %v", err, io.ErrClosedPipe)
	}
}

func TestCLIValidateProxy(t *testing.T) {
	path := writeScenarioFile(t, `
version: 1
name: proxy-test
seed: 42
proxy:
  type: websocket
  upstream:
    url: ws://localhost:9090/events
  downstream_to_upstream:
    transforms:
      - type: duplicate
        probability: 0.5
  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.5
      - type: drop
        probability: 0.2
`)
	var output, diagnostics bytes.Buffer
	if err := runCLI(context.Background(), []string{"validate", path}, &output, &diagnostics); err != nil {
		t.Fatal(err)
	}
	const counts = "Downstream to upstream transformers: 1\nUpstream to downstream transformers: 2\n"
	if !strings.Contains(output.String(), counts) {
		t.Fatalf("unexpected transformer counts:\n%s", &output)
	}
	if diagnostics.Len() != 0 {
		t.Fatalf("unexpected diagnostics: %s", &diagnostics)
	}
}
