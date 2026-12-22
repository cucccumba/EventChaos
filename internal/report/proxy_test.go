package report

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

func TestBuildProxyReport(t *testing.T) {
	now := time.Now()

	result := runner.Result{
		Mode:         runner.ModeProxy,
		ScenarioName: "proxy-test",
		Seed:         42,

		ProxyStats: &proxy.Stats{
			Seed:            42,
			Duration:        5 * time.Second,
			SessionStarted:  true,
			SessionDuration: 3 * time.Second,

			DownstreamToUpstream: proxy.DirectionStats{
				Seed: 123,

				Stats: engine.Stats{
					InputEvents:     10,
					PublishedEvents: 10,
				},
			},

			UpstreamToDownstream: proxy.DirectionStats{
				Seed: 456,

				Stats: engine.Stats{
					InputEvents:     20,
					PublishedEvents: 40,

					Transformers: []engine.TransformerStats{
						{
							Name:         "duplicate",
							InputEvents:  20,
							OutputEvents: 40,

							TransformerMetrics: metrics.TransformerMetrics{
								AddedEvents: 20,
							},
						},
					},
				},

				DiscardedReadEvents: 2,
				DiscardedReadBytes:  128,
			},

			Termination: proxy.Termination{
				Phase:     proxy.PhaseSession,
				Reason:    proxy.TerminationNormalClose,
				Direction: proxy.DownstreamToUpstream,
				Endpoint:  proxy.EndpointDownstream,
				Operation: proxy.OperationRead,
				Transport: testCloseStatus(1000),
			},
		},
	}

	report := Build(
		result,
		nil,
		now,
		now.Add(5*time.Second),
	)

	if report.Mode != "proxy" {
		t.Fatal("unexpected execution mode")
	}

	if report.Stats != nil {
		t.Fatal("unexpected streaming statistics")
	}

	if report.ProxyStats == nil {
		t.Fatal("missing proxy statistics")
	}

	stats := report.ProxyStats

	if stats.DurationMs != 5000 ||
		stats.SessionDurationMs != 3000 ||
		!stats.SessionStarted {
		t.Fatal("unexpected session statistics")
	}

	requests := stats.DownstreamToUpstream
	responses := stats.UpstreamToDownstream

	if requests.Seed != 123 ||
		requests.InputEvents != 10 ||
		requests.PublishedEvents != 10 {
		t.Fatal("unexpected request statistics")
	}

	if responses.Seed != 456 ||
		responses.InputEvents != 20 ||
		responses.PublishedEvents != 40 {
		t.Fatal("unexpected response statistics")
	}

	if len(responses.Transformers) != 1 ||
		responses.Transformers[0].AddedEvents != 20 {
		t.Fatal("unexpected transformer statistics")
	}

	if responses.DiscardedReadEvents != 2 ||
		responses.DiscardedReadBytes != 128 {
		t.Fatal("unexpected discarded event statistics")
	}

	if stats.Termination.Reason != "normal_close" {
		t.Fatal("unexpected termination reason")
	}

	if stats.Termination.CloseCode == nil ||
		*stats.Termination.CloseCode != 1000 {
		t.Fatal("unexpected close code")
	}
}

func TestBuildProxyTimeoutReport(t *testing.T) {
	now := time.Now()

	report := Build(
		runner.Result{
			Mode:         runner.ModeProxy,
			ScenarioName: "proxy-timeout",

			ProxyStats: &proxy.Stats{
				SessionStarted: false,

				Termination: proxy.Termination{
					Phase:     proxy.PhaseAccept,
					Reason:    proxy.TerminationAcceptTimeout,
					Endpoint:  proxy.EndpointDownstream,
					Operation: proxy.OperationAccept,
					Transport: testCloseStatus(-1),
					Err:       context.DeadlineExceeded,
				},
			},
		},
		context.DeadlineExceeded,
		now,
		now,
	)

	if report.Status != StatusTimeout {
		t.Fatal("unexpected execution status")
	}

	if report.ProxyStats == nil {
		t.Fatal("partial statistics were lost")
	}

	termination := report.ProxyStats.Termination

	if termination.Reason != "accept_timeout" {
		t.Fatal("unexpected termination reason")
	}

	if termination.CloseCode != nil {
		t.Fatal("unexpected websocket close code")
	}
}

func TestBuildProxyInitializationFailureReport(
	t *testing.T,
) {
	now := time.Now()

	report := Build(
		runner.Result{
			Mode:         runner.ModeProxy,
			ScenarioName: "proxy-build-failure",
			Seed:         42,
		},
		errors.New("listener initialization failed"),
		now,
		now,
	)

	if report.Mode != "proxy" {
		t.Fatal("execution mode was lost")
	}

	if report.Status != StatusFailed {
		t.Fatal("unexpected execution status")
	}

	if report.Stats != nil ||
		report.ProxyStats != nil {
		t.Fatal("unexpected runtime statistics")
	}
}

func TestProxyReportDoesNotExposeErrorDetails(
	t *testing.T,
) {
	const secret = "sensitive-test-token"

	failure := errors.New(
		"upstream URL contains " + secret,
	)

	now := time.Now()

	report := Build(
		runner.Result{
			Mode:         runner.ModeProxy,
			ScenarioName: "security-test",

			ProxyStats: &proxy.Stats{
				Termination: proxy.Termination{
					Phase: proxy.PhaseUpstreamConnect,

					Reason: proxy.TerminationUpstreamConnectFailure,

					Transport: testCloseStatus(-1),
					Err:       failure,
				},
			},
		},
		failure,
		now,
		now,
	)

	var output bytes.Buffer

	if err := WriteJSON(&output, report); err != nil {
		t.Fatal(err)
	}

	if strings.Contains(output.String(), secret) {
		t.Fatal("report exposed sensitive error details")
	}
}

func TestReportStatisticsByMode(t *testing.T) {
	tests := []struct {
		name      string
		result    runner.Result
		wantStats bool
		wantProxy bool
	}{
		{
			name: "streaming",
			result: runner.Result{
				Mode: runner.ModeStreaming,
			},
			wantStats: true,
		},
		{
			name:      "legacy",
			result:    runner.Result{},
			wantStats: true,
		},
		{
			name: "proxy",
			result: runner.Result{
				Mode:       runner.ModeProxy,
				ProxyStats: &proxy.Stats{},
			},
			wantProxy: true,
		},
		{
			name: "proxy build failure",
			result: runner.Result{
				Mode: runner.ModeProxy,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()

			report := Build(
				tt.result,
				nil,
				now,
				now,
			)

			data, err := json.Marshal(report)
			if err != nil {
				t.Fatal(err)
			}

			var raw map[string]json.RawMessage

			if err := json.Unmarshal(
				data,
				&raw,
			); err != nil {
				t.Fatal(err)
			}

			_, hasStats := raw["stats"]
			_, hasProxy := raw["proxy_stats"]

			if hasStats != tt.wantStats {
				t.Fatal("unexpected stats field")
			}

			if hasProxy != tt.wantProxy {
				t.Fatal("unexpected proxy_stats field")
			}
		})
	}
}
