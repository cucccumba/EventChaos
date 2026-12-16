package websocket

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestClassifyPreSessionTimeout(t *testing.T) {
	tests := []struct {
		name     string
		phase    TerminationPhase
		external bool
		want     TerminationReason
	}{
		{
			name:  "accept timeout",
			phase: PhaseAccept,
			want:  TerminationAcceptTimeout,
		},
		{
			name:  "connect timeout",
			phase: PhaseUpstreamConnect,
			want:  TerminationUpstreamConnectTimeout,
		},
		{
			name:     "parent deadline during accept",
			phase:    PhaseAccept,
			external: true,
			want:     TerminationDeadlineExceeded,
		},
		{
			name:     "parent deadline during connect",
			phase:    PhaseUpstreamConnect,
			external: true,
			want:     TerminationDeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := classifyPreSessionTermination(
				tt.phase,
				context.DeadlineExceeded,
				tt.external,
			)

			if result.Reason != tt.want {
				t.Fatalf(
					"reason = %s, want %s",
					result.Reason,
					tt.want,
				)
			}

			if result.Phase != tt.phase {
				t.Fatal("unexpected phase")
			}
		})
	}
}

func TestProxyRunWithCanceledContext(
	t *testing.T,
) {
	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	ctx, cancel := context.WithCancel(
		t.Context(),
	)

	cancel()

	done := runProxyAsync(ctx, proxy)

	select {
	case result := <-done:
		if !errors.Is(
			result.err,
			context.Canceled,
		) {
			t.Fatalf(
				"unexpected error: %v",
				result.err,
			)
		}

		if result.stats.SessionStarted {
			t.Fatal("session must not start")
		}

		if result.stats.Termination.Phase !=
			PhaseStartup {
			t.Fatal("unexpected termination phase")
		}

		if result.stats.Termination.Reason !=
			TerminationCanceled {
			t.Fatal("unexpected termination reason")
		}

	case <-time.After(3 * time.Second):
		t.Fatal("Run blocked with canceled context")
	}
}
