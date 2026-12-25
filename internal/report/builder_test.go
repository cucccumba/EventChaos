package report

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/proxy"
	"github.com/cucccumba/eventchaos/internal/runner"
)

func TestMapStatsScheduleMetrics(t *testing.T) {
	stats := engine.Stats{
		Transformers: []engine.TransformerStats{
			{
				Name: "drop", Scheduled: true, ScheduleState: "expired",
				ScheduleAllowedEvents: 50, ScheduleSkippedEvents: 100,
			},
			{Name: "duplicate"},
		},
	}
	result := mapStats(stats)
	if len(result.Transformers) != 2 {
		t.Fatalf("got %d transformers, want 2", len(result.Transformers))
	}
	first := result.Transformers[0]
	if !first.Scheduled || first.ScheduleState != "expired" ||
		first.ScheduleAllowedEvents != 50 || first.ScheduleSkippedEvents != 100 {
		t.Errorf("unexpected drop schedule metrics: %+v", first)
	}
	second := result.Transformers[1]
	if second.Scheduled || second.ScheduleState != "" ||
		second.ScheduleAllowedEvents != 0 || second.ScheduleSkippedEvents != 0 {
		t.Errorf("unexpected duplicate schedule metrics: %+v", second)
	}
}

func TestBuild(t *testing.T) {
	startedAt := time.Now()
	finishedAt := startedAt.Add(1500 * time.Millisecond)

	result := runner.Result{
		ScenarioName: "test-scenario",
		Seed:         0,

		Stats: engine.Stats{
			InputEvents:     10,
			PublishedEvents: 20,

			Transformers: []engine.TransformerStats{
				{
					Name:         "duplicate",
					InputEvents:  10,
					OutputEvents: 20,

					TransformerMetrics: metrics.TransformerMetrics{
						AddedEvents: 10,
					},
				},
			},
		},
	}

	report := Build(
		result,
		nil,
		startedAt,
		finishedAt,
	)

	if report.Version != CurrentVersion {
		t.Fatal("unexpected report version")
	}

	if report.Status != StatusSuccess {
		t.Fatal("expected successful execution")
	}

	if report.Scenario != "test-scenario" {
		t.Fatal("unexpected scenario name")
	}

	if report.Seed == nil || *report.Seed != 0 {
		t.Fatal("expected explicit zero seed")
	}

	if report.DurationMs != 1500 {
		t.Fatalf(
			"unexpected duration: %d",
			report.DurationMs,
		)
	}

	if report.Stats.InputEvents != 10 {
		t.Fatal("unexpected input events")
	}

	if report.Stats.PublishedEvents != 20 {
		t.Fatal("unexpected published events")
	}

	if len(report.Stats.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	transformer := report.Stats.Transformers[0]

	if transformer.Index != 0 ||
		transformer.Name != "duplicate" ||
		transformer.AddedEvents != 10 {
		t.Fatalf(
			"unexpected transformer: %+v",
			transformer,
		)
	}

	if report.Error != nil {
		t.Fatal("unexpected execution error")
	}
}

func TestBuildStatuses(t *testing.T) {
	tests := []struct {
		name string
		err  error

		wantStatus Status
		wantCode   string
		wantReason string
	}{
		{
			name:       "success",
			wantStatus: StatusSuccess,
		},
		{
			name:       "failed",
			err:        errors.New("execution failed"),
			wantStatus: StatusFailed,
			wantCode:   "execution_failed",
			wantReason: "error",
		},
		{
			name:       "canceled",
			err:        context.Canceled,
			wantStatus: StatusCanceled,
			wantCode:   "context_canceled",
			wantReason: "canceled",
		},
		{
			name:       "timeout",
			err:        context.DeadlineExceeded,
			wantStatus: StatusTimeout,
			wantCode:   "deadline_exceeded",
			wantReason: "timeout",
		},
		{
			name: "wrapped cancellation",
			err: fmt.Errorf(
				"source: %w",
				context.Canceled,
			),
			wantStatus: StatusCanceled,
			wantCode:   "context_canceled",
			wantReason: "canceled",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()

			report := Build(
				runner.Result{},
				tt.err,
				now,
				now,
			)

			if report.Status != tt.wantStatus {
				t.Fatalf(
					"unexpected status: %s",
					report.Status,
				)
			}

			if tt.wantCode == "" {
				if report.Error != nil {
					t.Fatal("unexpected error")
				}
				return
			}

			if report.Error == nil ||
				report.Error.Code != tt.wantCode {
				t.Fatal("unexpected error code")
			}

			if report.Error == nil ||
				report.TerminationReason != tt.wantReason {
				t.Fatal("unexpected reason")
			}
		})
	}
}

func TestBuildUnknownScenario(t *testing.T) {
	now := time.Now()

	report := Build(
		runner.Result{},
		errors.New("invalid YAML"),
		now,
		now,
	)

	if report.Seed != nil {
		t.Fatal("seed must be unknown")
	}

	if report.Scenario != "" {
		t.Fatal("scenario must be unknown")
	}

	if report.Stats.Transformers == nil {
		t.Fatal("expected initialized transformer slice")
	}
}

func TestBuildStreamingTerminationReason(t *testing.T) {
	reasons := []engine.TerminationReason{
		engine.SourceExhausted,
		engine.MaxInputEvents,
		engine.MaxPublishedEvents,
		engine.MaxDuration,
	}

	for _, reason := range reasons {
		t.Run(string(reason), func(t *testing.T) {
			result := runner.Result{
				Mode: runner.ModeStreaming,
				Stats: engine.Stats{
					TerminationReason: reason,
				},
			}

			now := time.Now()
			report := Build(result, nil, now, now)

			if report.Status != StatusSuccess {
				t.Fatal("expected successful execution")
			}

			if report.TerminationReason != string(reason) {
				t.Fatalf(
					"unexpected termination reason: %s",
					report.TerminationReason,
				)
			}

			if report.Error != nil {
				t.Fatal("unexpected execution error")
			}
		})
	}
}

func TestBuildProxyTerminationReason(t *testing.T) {
	tests := []struct {
		reason proxy.TerminationReason
		want   string
	}{
		{proxy.TerminationNormalClose, "peer_closed"},
		{proxy.TerminationMaxInputEvents, "max_input_events"},
		{proxy.TerminationMaxPublishedEvents, "max_published_events"},
	}

	for _, tt := range tests {
		t.Run(string(tt.reason), func(t *testing.T) {
			result := runner.Result{
				Mode: runner.ModeProxy,
				ProxyStats: &proxy.Stats{
					Termination: proxy.Termination{
						Reason: tt.reason,
					},
				},
			}

			now := time.Now()
			report := Build(result, nil, now, now)

			if report.Status != StatusSuccess {
				t.Fatal("expected successful execution")
			}

			if report.TerminationReason != tt.want {
				t.Fatalf("termination reason = %q, want %q", report.TerminationReason, tt.want)
			}

			if report.Error != nil {
				t.Fatal("unexpected execution error")
			}

			if report.ProxyStats == nil ||
				report.ProxyStats.Termination.Reason != string(tt.reason) {
				t.Fatal("unexpected proxy termination reason")
			}
		})
	}
}

func TestBuildProxyDurationLimit(t *testing.T) {
	tests := []struct {
		name       string
		proxyStats *proxy.Stats
	}{
		{name: "before proxy stats"},
		{
			name: "during proxy session",
			proxyStats: &proxy.Stats{
				Termination: proxy.Termination{Reason: proxy.TerminationNormalClose},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := runner.Result{
				Mode:       runner.ModeProxy,
				Stats:      engine.Stats{TerminationReason: engine.MaxDuration},
				ProxyStats: tt.proxyStats,
			}
			now := time.Now()
			report := Build(result, nil, now, now)

			if report.Status != StatusSuccess {
				t.Errorf("status = %q, want %q", report.Status, StatusSuccess)
			}
			if report.TerminationReason != "max_duration" {
				t.Errorf("termination reason = %q, want max_duration", report.TerminationReason)
			}
			if report.Error != nil {
				t.Errorf("unexpected report error: %v", report.Error)
			}
		})
	}
}

func TestBuildTerminationReasonErrorPriority(t *testing.T) {
	result := runner.Result{
		Mode:  runner.ModeStreaming,
		Stats: engine.Stats{TerminationReason: engine.MaxInputEvents},
	}
	now := time.Now()
	report := Build(result, errors.New("execution failed"), now, now)

	if report.Status != StatusFailed {
		t.Errorf("status = %q, want %q", report.Status, StatusFailed)
	}
	if report.TerminationReason != "error" {
		t.Errorf("termination reason = %q, want error", report.TerminationReason)
	}
}
