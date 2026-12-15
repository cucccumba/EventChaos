package websocket

import (
	"context"
	"errors"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
)

func TestProxyDirectionalEngineStats(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, client, peer, done :=
		newActiveProxy(t, ctx)

	for i := 0; i < 3; i++ {
		payload := []byte("request")

		if err := client.Write(
			ctx,
			ws.MessageText,
			payload,
		); err != nil {
			t.Fatal(err)
		}

		assertMessage(
			t,
			ctx,
			peer,
			ws.MessageText,
			payload,
		)
	}

	for i := 0; i < 5; i++ {
		payload := []byte("response")

		if err := peer.Write(
			ctx,
			ws.MessageText,
			payload,
		); err != nil {
			t.Fatal(err)
		}

		assertMessage(
			t,
			ctx,
			client,
			ws.MessageText,
			payload,
		)
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %v", err)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}

	proxy.mu.Lock()
	s := proxy.session
	proxy.mu.Unlock()

	if s == nil {
		t.Fatal("session was not created")
	}

	assertEngineStats(
		t,
		s.downstreamToUpstream.stats,
		4,
	)

	assertEngineStats(
		t,
		s.upstreamToDownstream.stats,
		5,
	)
}

func assertEngineStats(
	t *testing.T,
	stats engine.Stats,
	expected uint64,
) {
	t.Helper()

	if stats.InputEvents != expected {
		t.Errorf(
			"input events = %d, want %d",
			stats.InputEvents,
			expected,
		)
	}

	if stats.PublishedEvents != expected {
		t.Errorf(
			"published events = %d, want %d",
			stats.PublishedEvents,
			expected,
		)
	}

	if len(stats.Transformers) != 0 {
		t.Errorf(
			"expected empty pipeline, got %d transformers",
			len(stats.Transformers),
		)
	}

	if stats.Duration <= 0 {
		t.Error("expected positive execution duration")
	}
}

func TestDirectionsUseIndependentEngines(t *testing.T) {
	first := newDirection(
		DownstreamToUpstream,
		nil,
		nil,
		time.Second,
		engine.NewPipeline(),
	)

	second := newDirection(
		UpstreamToDownstream,
		nil,
		nil,
		time.Second,
		engine.NewPipeline(),
	)

	if first.executor == second.executor {
		t.Fatal("directions share the same Engine")
	}
}
