package websocket

import (
	"context"
	"errors"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/transform/sync_delay"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

// gatedPassthrough holds the first event until the test releases it.
type gatedPassthrough struct {
	started chan context.Context
	release chan struct{}
}

func newGatedPassthrough() *gatedPassthrough {
	return &gatedPassthrough{
		started: make(chan context.Context, 1),
		release: make(chan struct{}),
	}
}

func (*gatedPassthrough) Name() string { return "gated-passthrough" }

func (*gatedPassthrough) Flush(context.Context) ([]event.Event, error) {
	return nil, errors.New("unexpected flush during shutdown")
}

func (*gatedPassthrough) Metrics() metrics.TransformerMetrics {
	return metrics.TransformerMetrics{}
}

func (g *gatedPassthrough) Apply(ctx context.Context, ev event.Event) ([]event.Event, error) {
	select {
	case g.started <- ctx:
	default:
	}
	select {
	case <-g.release:
		return []event.Event{ev}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (g *gatedPassthrough) factory(int64) ([]engine.Transformer, error) {
	return []engine.Transformer{g}, nil
}

func TestProxyNormalCloseDrainsReadBuffer(t *testing.T) {
	for _, direction := range []Direction{UpstreamToDownstream, DownstreamToUpstream} {
		t.Run(string(direction), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			forward, reverse := newGatedPassthrough(), newGatedPassthrough()
			client, peer, done := newChaosProxy(t, ctx, func(o *Options) {
				if direction == DownstreamToUpstream {
					o.DownstreamToUpstream.TransformerFactory = forward.factory
					o.UpstreamToDownstream.TransformerFactory = reverse.factory
				} else {
					o.UpstreamToDownstream.TransformerFactory = forward.factory
					o.DownstreamToUpstream.TransformerFactory = reverse.factory
				}
			})
			sender, receiver := peer, client
			if direction == DownstreamToUpstream {
				sender, receiver = client, peer
			}

			writeMessage(t, ctx, receiver, ws.MessageText, []byte("reverse"))
			var reverseCtx context.Context
			select {
			case reverseCtx = <-reverse.started:
			case <-ctx.Done():
				t.Fatal("reverse transformer did not start")
			}

			messages := []string{"first", "second", "third"}
			for _, msg := range messages {
				writeMessage(t, ctx, sender, ws.MessageText, []byte(msg))
			}
			// The close handshake acknowledges receipt of the close frame.
			// With the forwarder still gated, at least two events are queued.
			if err := sender.Close(ws.StatusNormalClosure, ""); err != nil {
				t.Fatal(err)
			}
			select {
			case <-reverseCtx.Done():
			case <-ctx.Done():
				t.Fatal("reverse transformer did not stop on peer close")
			}
			close(forward.release)
			for _, msg := range messages {
				assertMessage(t, ctx, receiver, ws.MessageText, []byte(msg))
			}
			if _, _, err := receiver.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
				t.Fatalf("expected close code 1000 after last event, got %v", err)
			}

			select {
			case result := <-done:
				term := result.stats.Termination
				if result.err != nil || !term.IsNormal() || term.Direction != direction {
					t.Fatalf("unexpected termination %+v, err %v", term, result.err)
				}
				stats := result.stats.UpstreamToDownstream
				if direction == DownstreamToUpstream {
					stats = result.stats.DownstreamToUpstream
				}
				if stats.Stats.InputEvents != 3 || stats.Stats.PublishedEvents != 3 {
					t.Fatalf("unexpected forwarding stats %+v", stats.Stats)
				}
				if stats.DiscardedReadEvents != 0 || stats.DiscardedReadBytes != 0 {
					t.Fatalf("unexpected discards %+v", stats)
				}
			case <-ctx.Done():
				t.Fatal("proxy did not stop")
			}
		})
	}
}

func closeUpstreamWithQueuedEvent(
	t *testing.T, ctx context.Context, code ws.StatusCode, timeout time.Duration,
) (*ws.Conn, <-chan proxyRunResult) {
	t.Helper()
	gate := newGatedPassthrough()
	client, peer, done := newChaosProxy(t, ctx, func(o *Options) {
		o.DrainTimeout = timeout
		o.UpstreamToDownstream.TransformerFactory = gate.factory
	})
	writeMessage(t, ctx, peer, ws.MessageText, []byte("in flight"))
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatal("transformer did not start")
	}
	writeMessage(t, ctx, peer, ws.MessageText, []byte("queued"))
	if err := peer.Close(code, ""); err != nil {
		t.Fatal(err)
	}
	return client, done
}

func TestProxyNormalCloseDrainTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, done := closeUpstreamWithQueuedEvent(t, ctx, ws.StatusNormalClosure, 50*time.Millisecond)
	select {
	case result := <-done:
		term := result.stats.Termination
		if !errors.Is(result.err, context.DeadlineExceeded) || term.Reason != TerminationDrainTimeout ||
			term.Operation != OperationDrain || term.Endpoint != EndpointUpstream {
			t.Fatalf("unexpected termination %+v, err %v", term, result.err)
		}
		stats := result.stats.UpstreamToDownstream
		if stats.Stats.PublishedEvents != 0 || stats.DiscardedReadEvents != 1 || stats.DiscardedReadBytes != 6 {
			t.Fatalf("unexpected drain stats %+v", stats)
		}
	case <-ctx.Done():
		t.Fatal("drain timeout did not stop the session")
	}
}

func TestProxyGoingAwaySkipsDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, done := closeUpstreamWithQueuedEvent(t, ctx, ws.StatusGoingAway, time.Minute)
	if _, _, err := client.Read(ctx); ws.CloseStatus(err) != ws.StatusGoingAway {
		t.Fatalf("expected immediate close code 1001, got %v", err)
	}
	select {
	case result := <-done:
		term := result.stats.Termination
		if result.err != nil || !term.IsNormal() || term.CloseCode != ws.StatusGoingAway {
			t.Fatalf("unexpected termination %+v, err %v", term, result.err)
		}
		stats := result.stats.UpstreamToDownstream
		if stats.Stats.PublishedEvents != 0 || stats.DiscardedReadEvents != 1 {
			t.Fatalf("unexpected forwarding stats %+v", stats)
		}
	case <-ctx.Done():
		t.Fatal("proxy did not stop after going away")
	}
}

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
