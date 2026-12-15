package websocket

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
)

func TestProxyRejectsConcurrentRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, client, peer, done :=
		newActiveProxy(t, ctx)

	_, err := proxy.Run(ctx)

	if !errors.Is(err, ErrProxyAlreadyStarted) {
		t.Fatalf(
			"expected ErrProxyAlreadyStarted, got %v",
			err,
		)
	}

	// The rejected Run must not affect
	// the original active session.
	payload := []byte("still-active")

	writeMessage(
		t, ctx, client,
		ws.MessageText, payload,
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText, payload,
	)

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf(
				"unexpected run error: %v",
				err,
			)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not terminate")
	}
}

func TestProxySimultaneousDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	client, peer, done :=
		newChaosProxy(t, ctx, nil)

	payload := []byte("ready")

	writeMessage(
		t, ctx, client,
		ws.MessageText, payload,
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText, payload,
	)

	start := make(chan struct{})

	var workers sync.WaitGroup

	for _, conn := range []*ws.Conn{
		client,
		peer,
	} {
		workers.Add(1)

		go func(conn *ws.Conn) {
			defer workers.Done()

			<-start

			_ = conn.CloseNow()
		}(conn)
	}

	close(start)

	workers.Wait()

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

		if termination.Endpoint != EndpointDownstream &&
			termination.Endpoint != EndpointUpstream {
			t.Fatal("missing termination endpoint")
		}

		if termination.Operation != OperationRead {
			t.Fatal("unexpected termination operation")
		}

		if termination.Err == nil {
			t.Fatal("primary cause was lost")
		}

		if !errors.Is(result.err, termination.Err) {
			t.Fatal("Run did not preserve primary cause")
		}

	case <-ctx.Done():
		t.Fatal("proxy did not terminate")
	}
}

func TestProxyDoesNotFlushOnShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	processed := make(chan struct{}, 3)

	client, _, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.DownstreamToUpstream.TransformerFactory =
				func(seed int64) ([]engine.Transformer, error) {
					tr, err := reorder.New(5, seed)
					if err != nil {
						return nil, err
					}

					return []engine.Transformer{
						&observedTransformer{
							Transformer: tr,
							processed:   processed,
						},
					}, nil
				}
		},
	)

	for _, payload := range []string{
		"first",
		"second",
		"third",
	} {
		writeMessage(
			t, ctx, client,
			ws.MessageText, []byte(payload),
		)
	}

	for i := 0; i < 3; i++ {
		select {
		case <-processed:

		case <-ctx.Done():
			t.Fatal("transformer did not process all events")
		}
	}

	stats := stopChaosProxy(
		t, cancel, done,
	)

	direction := stats.DownstreamToUpstream

	if direction.Stats.InputEvents != 3 {
		t.Fatal("unexpected input event count")
	}

	if direction.Stats.PublishedEvents != 0 {
		t.Fatal("buffered events were published during shutdown")
	}

	if direction.DiscardedReadEvents != 0 {
		t.Fatal("unexpected discarded reader events")
	}

	if len(direction.Stats.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	tr := direction.Stats.Transformers[0]

	if tr.BufferedEvents != 3 {
		t.Fatalf(
			"buffered events = %d, want 3",
			tr.BufferedEvents,
		)
	}

	if tr.OutputEvents != 0 {
		t.Fatal("unexpected transformer output")
	}

	if tr.FlushErrors != 0 {
		t.Fatal("unexpected flush errors")
	}
}

func TestProxyUnresponsiveClosePeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		20*time.Second,
	)
	defer cancel()

	client, peer, done :=
		newChaosProxy(t, ctx, nil)

	payload := []byte("ready")

	writeMessage(
		t, ctx, client,
		ws.MessageText, payload,
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText, payload,
	)

	// The client intentionally does not call Read
	// and therefore does not process the Close frame.

	if err := peer.Close(
		ws.StatusNormalClosure,
		"",
	); err != nil {
		t.Fatal(err)
	}

	select {
	case result := <-done:
		termination := result.stats.Termination

		if !termination.IsNormal() {
			t.Fatalf(
				"unexpected termination: %+v",
				termination,
			)
		}

		if termination.Endpoint != EndpointUpstream {
			t.Fatal("unexpected termination endpoint")
		}

		if termination.CloseCode != ws.StatusNormalClosure {
			t.Fatal("original close code was lost")
		}

		if result.err == nil {
			t.Fatal("expected close handshake error")
		}

	case <-ctx.Done():
		t.Fatal("proxy did not terminate after close timeout")
	}
}

func TestProxyReleasesListener(t *testing.T) {
	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	address := proxy.Addr().String()

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	var lc net.ListenConfig

	listener, err := lc.Listen(
		t.Context(),
		"tcp",
		address,
	)
	if err != nil {
		t.Fatalf(
			"listener address was not released: %v",
			err,
		)
	}

	defer listener.Close()
}

func TestProxyRepeatedLifecycle(t *testing.T) {
	const iterations = 20

	for i := 0; i < iterations; i++ {
		ctx, cancel := context.WithTimeout(
			t.Context(),
			5*time.Second,
		)

		proxy, _, _, done :=
			newActiveProxy(t, ctx)

		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf(
					"iteration %d: unexpected error: %v",
					i,
					err,
				)
			}

		case <-time.After(5 * time.Second):
			t.Fatalf(
				"iteration %d: proxy did not terminate",
				i,
			)
		}

		if err := proxy.Close(); err != nil {
			t.Fatalf(
				"iteration %d: close failed: %v",
				i,
				err,
			)
		}

		proxy.mu.Lock()

		s := proxy.session

		proxy.mu.Unlock()

		if s == nil {
			t.Fatal("session was not created")
		}

		if s.downstream != nil ||
			s.upstream != nil ||
			s.downstreamReader != nil ||
			s.upstreamReader != nil {
			t.Fatalf(
				"iteration %d: runtime resources retained",
				i,
			)
		}

		if s.downstreamToUpstream.executor != nil ||
			s.upstreamToDownstream.executor != nil {
			t.Fatalf(
				"iteration %d: engines retained",
				i,
			)
		}

		select {
		case <-s.done:
			// Session completed.

		default:
			t.Fatal("session completion was not signaled")
		}
	}
}
