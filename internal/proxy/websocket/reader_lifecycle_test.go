package websocket

import (
	"context"
	"errors"
	"slices"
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
	started    chan context.Context
	release    chan struct{}
	flush      func(context.Context) error
	flushCalls int
}

func newGatedPassthrough() *gatedPassthrough {
	return &gatedPassthrough{
		started: make(chan context.Context, 1),
		release: make(chan struct{}),
	}
}

func (*gatedPassthrough) Name() string { return "gated-passthrough" }

func (g *gatedPassthrough) Flush(ctx context.Context) ([]event.Event, error) {
	g.flushCalls++
	if g.flush != nil {
		return nil, g.flush(ctx)
	}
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

func (g *gatedPassthrough) factory(int64) ([]engine.PipelineStep, error) {
	return []engine.PipelineStep{{Transformer: g}}, nil
}

func TestProxyNormalCloseDrainsReadBuffer(t *testing.T) {
	for _, direction := range []Direction{UpstreamToDownstream, DownstreamToUpstream} {
		t.Run(string(direction), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			forward, reverse := newGatedPassthrough(), newGatedPassthrough()
			forward.flush = func(context.Context) error { return nil }
			client, peer, done := newChaosProxy(t, ctx, func(o *Options) {
				if direction == DownstreamToUpstream {
					o.DownstreamToUpstream.PipelineStepFactory = forward.factory
					o.UpstreamToDownstream.PipelineStepFactory = reverse.factory
				} else {
					o.UpstreamToDownstream.PipelineStepFactory = forward.factory
					o.DownstreamToUpstream.PipelineStepFactory = reverse.factory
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
				if forward.flushCalls != 1 || reverse.flushCalls != 0 {
					t.Fatalf("forward/reverse flush calls = %d/%d, want 1/0", forward.flushCalls, reverse.flushCalls)
				}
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

func closeNormally(t *testing.T, conn *ws.Conn) {
	t.Helper()
	if err := conn.Close(ws.StatusNormalClosure, ""); err != nil {
		t.Fatal(err)
	}
}

func awaitCloseResult(t *testing.T, ctx context.Context, done <-chan proxyRunResult) proxyRunResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatal("proxy did not finish after normal close")
		return proxyRunResult{}
	}
}

func TestProxyNormalCloseFlushesReorderBuffer(t *testing.T) {
	for _, direction := range []Direction{DownstreamToUpstream, UpstreamToDownstream} {
		t.Run(string(direction), func(t *testing.T) {
			ctx := limitTestContext(t)
			client, peer, done := newChaosProxy(t, ctx, bufferBothDirections)
			sender, receiver := client, peer
			if direction == UpstreamToDownstream {
				sender, receiver = peer, client
			}
			want := []string{"first", "second"}
			for _, msg := range want {
				writeMessage(t, ctx, sender, ws.MessageText, []byte(msg))
			}
			closeNormally(t, sender)
			got := readPayloads(t, ctx, receiver, len(want))
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("flushed messages = %v, want %v", got, want)
			}
			if _, _, err := receiver.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
				t.Fatalf("expected normal close after flush, got %v", err)
			}
			result := awaitCloseResult(t, ctx, done)
			term := result.stats.Termination
			if result.err != nil || term.Reason != TerminationNormalClose || term.Direction != direction {
				t.Fatalf("unexpected termination %+v, err %v", term, result.err)
			}
		})
	}
}

func TestProxyNormalCloseFlushTimeout(t *testing.T) {
	ctx := limitTestContext(t)
	gate := newGatedPassthrough()
	gate.flush = func(ctx context.Context) error {
		<-ctx.Done()
		return context.Cause(ctx)
	}
	client, _, done := newChaosProxy(t, ctx, func(o *Options) {
		o.DrainTimeout = 50 * time.Millisecond
		o.DownstreamToUpstream.PipelineStepFactory = gate.factory
	})
	closeNormally(t, client)
	result := awaitCloseResult(t, ctx, done)
	term := result.stats.Termination
	if gate.flushCalls != 1 || !errors.Is(result.err, context.DeadlineExceeded) ||
		term.Reason != TerminationDrainTimeout || term.Operation != OperationDrain || term.Endpoint != EndpointDownstream {
		t.Fatalf("flush calls = %d, termination %+v, err %v", gate.flushCalls, term, result.err)
	}
}

func TestProxyNormalCloseFlushRespectsPublishedLimit(t *testing.T) {
	ctx := limitTestContext(t)
	client, peer, done := newLimitedChaosProxy(t, ctx, bufferBothDirections, 0, 1)
	writeMessage(t, ctx, client, ws.MessageText, []byte("first"))
	writeMessage(t, ctx, client, ws.MessageText, []byte("second"))
	closeNormally(t, client)
	got := readPayloads(t, ctx, peer, 1)[0]
	if got != "first" && got != "second" {
		t.Fatalf("unexpected flushed message %q", got)
	}
	stats := awaitLimit(t, ctx, done, TerminationMaxPublishedEvents)
	if _, payload, err := peer.Read(ctx); err == nil {
		t.Fatalf("received extra message after publication limit: %q", payload)
	}
	if stats.TotalInputEvents() != 2 || stats.TotalPublishedEvents() != 1 {
		t.Fatalf("input = %d, published = %d", stats.TotalInputEvents(), stats.TotalPublishedEvents())
	}
}

func TestProxyNormalCloseFlushFailure(t *testing.T) {
	ctx := limitTestContext(t)
	wantErr := errors.New("flush failed")
	gate := newGatedPassthrough()
	gate.flush = func(context.Context) error { return wantErr }
	client, _, done := newChaosProxy(t, ctx, func(o *Options) {
		o.DownstreamToUpstream.PipelineStepFactory = gate.factory
	})
	closeNormally(t, client)
	result := awaitCloseResult(t, ctx, done)
	term := result.stats.Termination
	if !errors.Is(result.err, wantErr) || term.Reason != TerminationTransformerFailure ||
		term.Operation != OperationTransform || term.Direction != DownstreamToUpstream {
		t.Fatalf("unexpected termination %+v, err %v", term, result.err)
	}
}

func closeUpstreamWithQueuedEvent(
	t *testing.T, ctx context.Context, code ws.StatusCode, timeout time.Duration,
) (*ws.Conn, <-chan proxyRunResult) {
	t.Helper()
	gate := newGatedPassthrough()
	client, peer, done := newChaosProxy(t, ctx, func(o *Options) {
		o.DrainTimeout = timeout
		o.UpstreamToDownstream.PipelineStepFactory = gate.factory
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
		if result.err != nil || !term.IsNormal() || term.Transport != CloseStatus(ws.StatusGoingAway) {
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
			o.DownstreamToUpstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					tr, err := sync_delay.New(
						1,
						30*time.Second,
						30*time.Second,
						seed,
					)
					if err != nil {
						return nil, err
					}

					return []engine.PipelineStep{{Transformer: &startedTransformer{
						Transformer: tr,
						started:     started,
					}}}, nil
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

			o.DownstreamToUpstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					tr, err := sync_delay.New(
						1,
						30*time.Second,
						30*time.Second,
						seed,
					)
					if err != nil {
						return nil, err
					}

					return []engine.PipelineStep{{Transformer: &startedTransformer{
						Transformer: tr,
						started:     started,
					}}}, nil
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
