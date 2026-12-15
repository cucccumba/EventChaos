package websocket

import (
	"context"
	"errors"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/transform/sync_delay"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestProxyDisconnectDuringSyncDelay(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	started := make(chan struct{}, 1)

	client, _, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.DownstreamToUpstream.TransformerFactory =
				func(seed int64) ([]engine.Transformer, error) {
					tr, err := sync_delay.New(
						1,
						30*time.Second,
						30*time.Second,
						seed,
					)
					if err != nil {
						return nil, err
					}

					return []engine.Transformer{
						&startedTransformer{
							Transformer: tr,
							started:     started,
						},
					}, nil
				}
		},
	)

	writeMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("delayed-request"),
	)

	select {
	case <-started:

	case <-ctx.Done():
		t.Fatal("transformer did not start")
	}

	_ = client.CloseNow()

	select {
	case result := <-done:
		if result.err == nil {
			t.Fatal("expected disconnect error")
		}

		termination := result.stats.Termination

		if termination.Reason != TerminationReadFailure &&
			termination.Reason != TerminationUnexpectedClose {
			t.Fatalf(
				"unexpected termination: %+v",
				termination,
			)
		}

		if termination.Endpoint != EndpointDownstream {
			t.Fatal("unexpected endpoint")
		}

		stats := result.stats.DownstreamToUpstream.Stats

		if stats.InputEvents != 1 ||
			stats.PublishedEvents != 0 {
			t.Fatalf(
				"unexpected stats: %+v",
				stats,
			)
		}

	case <-time.After(3 * time.Second):
		t.Fatal("disconnect did not interrupt sync delay")
	}
}

func TestProxyOverflowDuringTransformation(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	started := make(chan struct{}, 1)

	client, _, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.Downstream.ReadBuffer =
				transport.ReadBufferLimits{
					MaxEvents: 2,
					MaxBytes:  1024,
				}

			o.DownstreamToUpstream.TransformerFactory =
				func(seed int64) ([]engine.Transformer, error) {
					tr, err := sync_delay.New(
						1,
						30*time.Second,
						30*time.Second,
						seed,
					)
					if err != nil {
						return nil, err
					}

					return []engine.Transformer{
						&startedTransformer{
							Transformer: tr,
							started:     started,
						},
					}, nil
				}
		},
	)

	writeMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("processing"),
	)

	select {
	case <-started:

	case <-ctx.Done():
		t.Fatal("transformer did not start")
	}

	for _, payload := range []string{
		"one",
		"two",
		"overflow",
	} {
		writeMessage(
			t, ctx, client,
			ws.MessageText,
			[]byte(payload),
		)
	}

	select {
	case result := <-done:
		if !errors.Is(
			result.err,
			transport.ErrReadQueueFull,
		) {
			t.Fatalf(
				"unexpected error: %v",
				result.err,
			)
		}

		if result.stats.Termination.Reason !=
			TerminationBufferOverflow {
			t.Fatalf(
				"unexpected termination: %+v",
				result.stats.Termination,
			)
		}

		direction :=
			result.stats.DownstreamToUpstream

		if direction.DiscardedReadEvents != 2 {
			t.Errorf(
				"discarded events = %d, want 2",
				direction.DiscardedReadEvents,
			)
		}

		if direction.DiscardedReadBytes != 6 {
			t.Errorf(
				"discarded bytes = %d, want 6",
				direction.DiscardedReadBytes,
			)
		}

		if direction.Stats.InputEvents != 1 ||
			direction.Stats.PublishedEvents != 0 {
			t.Fatalf(
				"unexpected stats: %+v",
				direction.Stats,
			)
		}

	case <-time.After(3 * time.Second):
		t.Fatal("overflow did not interrupt transformation")
	}
}
