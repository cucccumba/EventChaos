package report

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/runner"
)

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
		},
		{
			name:       "canceled",
			err:        context.Canceled,
			wantStatus: StatusCanceled,
			wantCode:   "context_canceled",
		},
		{
			name:       "timeout",
			err:        context.DeadlineExceeded,
			wantStatus: StatusTimeout,
			wantCode:   "deadline_exceeded",
		},
		{
			name: "wrapped cancellation",
			err: fmt.Errorf(
				"source: %w",
				context.Canceled,
			),
			wantStatus: StatusCanceled,
			wantCode:   "context_canceled",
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
