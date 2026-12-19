package websocket

import (
	"context"
	"errors"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

type proxyRunResult struct {
	stats ProxyStats
	err   error
}

func runProxyAsync(
	ctx context.Context,
	proxy *Proxy,
) <-chan proxyRunResult {
	done := make(chan proxyRunResult, 1)

	go func() {
		stats, err := proxy.Run(ctx, 0, 0)

		done <- proxyRunResult{
			stats: stats,
			err:   err,
		}
	}()

	return done
}

func TestProxyStats(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	upstreamURL, accepted := newTestUpstream(t)

	options := validOptions()
	options.Seed = 42
	options.Upstream.URL = upstreamURL

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := runProxyAsync(ctx, proxy)

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	var peer *ws.Conn

	select {
	case peer = <-accepted:
	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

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

	var result proxyRunResult

	select {
	case result = <-done:

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}

	if !errors.Is(
		result.err,
		context.Canceled,
	) {
		t.Fatalf(
			"unexpected error: %v",
			result.err,
		)
	}

	stats := result.stats

	if stats.Seed != options.Seed {
		t.Fatal("unexpected scenario seed")
	}

	if !stats.SessionStarted {
		t.Fatal("expected active session")
	}

	if stats.Duration <= 0 {
		t.Fatal("expected positive duration")
	}

	if stats.SessionDuration < 0 {
		t.Fatal("expected positive session duration")
	}

	if stats.SessionDuration > stats.Duration {
		t.Fatal("session duration exceeds total duration")
	}

	assertEngineStats(
		t,
		stats.DownstreamToUpstream.Stats,
		3,
	)

	assertEngineStats(
		t,
		stats.UpstreamToDownstream.Stats,
		5,
	)

	if stats.TotalInputEvents() != 8 {
		t.Fatal("unexpected total input events")
	}

	if stats.TotalPublishedEvents() != 8 {
		t.Fatal("unexpected total published events")
	}

	if stats.DownstreamToUpstream.Seed !=
		deriveDirectionalSeed(
			options.Seed,
			DownstreamToUpstream,
		) {
		t.Fatal("unexpected downstream seed")
	}

	if stats.UpstreamToDownstream.Seed !=
		deriveDirectionalSeed(
			options.Seed,
			UpstreamToDownstream,
		) {
		t.Fatal("unexpected upstream seed")
	}
}

func TestProxyStatsBeforeSession(t *testing.T) {
	options := validOptions()

	options.Seed = 42

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.Downstream.AcceptTimeout =
		50 * time.Millisecond

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	stats, err := proxy.Run(ctx, 0, 0)

	if !errors.Is(
		err,
		context.DeadlineExceeded,
	) {
		t.Fatalf(
			"unexpected error: %v",
			err,
		)
	}

	if ctx.Err() != nil {
		t.Fatal("parent context expired")
	}

	if stats.Seed != 42 {
		t.Fatal("unexpected scenario seed")
	}

	if stats.SessionStarted {
		t.Fatal("session must not have started")
	}

	if stats.SessionDuration != 0 {
		t.Fatal("unexpected session duration")
	}

	if stats.Duration <= 0 {
		t.Fatal("expected positive duration")
	}

	if stats.TotalInputEvents() != 0 {
		t.Fatal("unexpected input events")
	}

	if stats.TotalPublishedEvents() != 0 {
		t.Fatal("unexpected published events")
	}

	termination := stats.Termination

	if termination.Phase != PhaseAccept {
		t.Fatalf(
			"unexpected phase: %v",
			termination.Phase,
		)
	}

	if termination.Reason != TerminationAcceptTimeout {
		t.Fatalf(
			"unexpected termination: %+v",
			termination,
		)
	}

	if termination.Endpoint != EndpointDownstream {
		t.Fatal("unexpected endpoint")
	}

	if termination.Operation != OperationAccept {
		t.Fatal("unexpected operation")
	}
}
