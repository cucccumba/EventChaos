package websocket

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/proxy/websocket/session"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
)

func newTestProxy(t *testing.T) *Proxy {
	t.Helper()

	upstreamURL, _ := wsutil.NewServer(t)

	options := validOptions()

	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := proxy.Close(); err != nil {
			t.Error(err)
		}
	})

	return proxy
}

func TestNewProxy(t *testing.T) {
	proxy := newTestProxy(t)

	addr, ok := proxy.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatal("expected TCP address")
	}

	if addr.Port == 0 {
		t.Fatal("expected allocated port")
	}

	expectedURL := "ws://" +
		addr.String() +
		"/events"

	if proxy.URL() != expectedURL {
		t.Fatalf(
			"URL = %q, want %q",
			proxy.URL(),
			expectedURL,
		)
	}
}

func TestNewProxyInvalidOptions(t *testing.T) {
	options := validOptions()
	options.Upstream.URL = ""

	proxy, err := New(
		t.Context(),
		options,
	)

	if err == nil {
		_ = proxy.Close()
		t.Fatal("expected validation error")
	}
}

func TestProxyClose(t *testing.T) {
	proxy := newTestProxy(t)

	address := proxy.Addr().String()

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	conn, err := net.DialTimeout(
		"tcp",
		address,
		time.Second,
	)

	if err == nil {
		_ = conn.Close()
		t.Fatal("listener is still accepting connections")
	}
}

func TestProxyCloseIdempotent(t *testing.T) {
	proxy := newTestProxy(t)

	for i := 0; i < 3; i++ {
		if err := proxy.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProxyMarkStarted(t *testing.T) {
	proxy := newTestProxy(t)
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)

	if err := proxy.markStarted(cancel); err != nil {
		t.Fatal(err)
	}

	err := proxy.markStarted(cancel)

	if !errors.Is(err, ErrProxyAlreadyStarted) {
		t.Fatalf(
			"expected ErrProxyAlreadyStarted, got %v",
			err,
		)
	}
}

func TestProxyStartAfterClose(t *testing.T) {
	proxy := newTestProxy(t)
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	err := proxy.markStarted(cancel)

	if !errors.Is(err, ErrProxyClosed) {
		t.Fatalf(
			"expected ErrProxyClosed, got %v",
			err,
		)
	}
}

func limitTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func awaitLimit(t *testing.T, ctx context.Context, done <-chan proxyRunResult, reason TerminationReason) ProxyStats {
	t.Helper()
	select {
	case result := <-done:
		if result.err != nil || result.stats.Termination.Reason != reason {
			t.Fatalf("expected %s, got %+v (err %v)", reason, result.stats.Termination, result.err)
		}
		return result.stats
	case <-ctx.Done():
		t.Fatal("proxy did not stop at event limit")
		return ProxyStats{}
	}
}

func testSharedLimit(t *testing.T, maxInput, maxPublished uint64, reason TerminationReason) {
	t.Helper()
	ctx := limitTestContext(t)
	client, peer, done := newLimitedChaosProxy(t, ctx, nil, maxInput, maxPublished)
	writeMessage(t, ctx, client, ws.MessageText, []byte("request"))
	assertMessage(t, ctx, peer, ws.MessageText, []byte("request"))
	writeMessage(t, ctx, peer, ws.MessageText, []byte("reply"))
	assertMessage(t, ctx, client, ws.MessageText, []byte("reply"))
	stats := awaitLimit(t, ctx, done, reason)
	assertEngineStats(t, stats.DownstreamToUpstream.Stats, 1)
	assertEngineStats(t, stats.UpstreamToDownstream.Stats, 1)
}

func TestProxyMaxInputEvents(t *testing.T) {
	testSharedLimit(t, 2, 0, session.TerminationMaxInputEvents)
}

func TestProxyTimedFlushReachesPublishedLimit(t *testing.T) {
	ctx := limitTestContext(t)
	client, peer, done := newLimitedChaosProxy(t, ctx, func(o *Options) {
		o.DownstreamToUpstream.PipelineStepFactory = timedReorderFactory(50 * time.Millisecond)
	}, 0, 1)
	writeMessage(t, ctx, client, ws.MessageText, []byte("A1"))
	assertMessage(t, ctx, peer, ws.MessageText, []byte("A1"))
	stats := awaitLimit(t, ctx, done, session.TerminationMaxPublishedEvents)
	if input, published := stats.TotalInputEvents(), stats.TotalPublishedEvents(); input != 1 || published != 1 {
		t.Fatalf("input = %d, published = %d, want 1 each", input, published)
	}
}

func TestProxyMaxPublishedEvents(t *testing.T) {
	testSharedLimit(t, 0, 2, session.TerminationMaxPublishedEvents)
}

func bufferBothDirections(o *Options) {
	factory := func(seed int64) ([]engine.PipelineStep, error) {
		tr, err := reorder.New(3, seed)
		return []engine.PipelineStep{{Transformer: tr}}, err
	}
	o.DownstreamToUpstream.PipelineStepFactory = factory
	o.UpstreamToDownstream.PipelineStepFactory = factory
}

func TestProxyMaxInputEventsFlush(t *testing.T) {
	ctx := limitTestContext(t)
	client, peer, done := newLimitedChaosProxy(t, ctx, bufferBothDirections, 2, 0)
	writeMessage(t, ctx, client, ws.MessageText, []byte("request"))
	writeMessage(t, ctx, peer, ws.MessageText, []byte("reply"))
	assertMessage(t, ctx, peer, ws.MessageText, []byte("request"))
	assertMessage(t, ctx, client, ws.MessageText, []byte("reply"))
	awaitLimit(t, ctx, done, session.TerminationMaxInputEvents)
}

func TestProxyCombinedLimits(t *testing.T) {
	ctx := limitTestContext(t)
	client, peer, done := newLimitedChaosProxy(t, ctx, bufferBothDirections, 2, 1)
	writeMessage(t, ctx, client, ws.MessageText, []byte("request"))
	writeMessage(t, ctx, peer, ws.MessageText, []byte("reply"))
	stats := awaitLimit(t, ctx, done, session.TerminationMaxPublishedEvents)
	down, up := stats.DownstreamToUpstream.Stats, stats.UpstreamToDownstream.Stats
	if down.InputEvents != 1 || up.InputEvents != 1 || down.PublishedEvents+up.PublishedEvents != 1 {
		t.Fatalf("unexpected flush stats: downstream %+v, upstream %+v", down, up)
	}
}

func TestProxyConcurrentPublicationLimit(t *testing.T) {
	ctx := limitTestContext(t)
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	factory := func(seed int64) ([]engine.PipelineStep, error) {
		return []engine.PipelineStep{{Transformer: &publicationBarrier{ready: ready, release: release}}}, nil
	}
	client, peer, done := newLimitedChaosProxy(t, ctx, func(o *Options) {
		o.DownstreamToUpstream.PipelineStepFactory = factory
		o.UpstreamToDownstream.PipelineStepFactory = factory
	}, 0, 1)
	writeMessage(t, ctx, client, ws.MessageText, []byte("request"))
	writeMessage(t, ctx, peer, ws.MessageText, []byte("reply"))
	for range 2 {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal("both directions did not reach the publication barrier")
		}
	}
	close(release)
	stats := awaitLimit(t, ctx, done, session.TerminationMaxPublishedEvents)
	down, up := stats.DownstreamToUpstream.Stats, stats.UpstreamToDownstream.Stats
	if down.PublishedEvents+up.PublishedEvents != 1 {
		t.Fatalf("expected one publication, got downstream %d, upstream %d", down.PublishedEvents, up.PublishedEvents)
	}
}

type publicationBarrier struct {
	failingTransformer
	ready   chan<- struct{}
	release <-chan struct{}
}

func (b *publicationBarrier) Apply(ctx context.Context, ev event.Event) ([]event.Event, error) {
	b.ready <- struct{}{}
	select {
	case <-b.release:
		return []event.Event{ev}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestProxyInputLimitWithIdleDirection(t *testing.T) {
	ctx := limitTestContext(t)

	client, peer, done := newLimitedChaosProxy(
		t, ctx, nil, 1, 0,
	)

	writeMessage(
		t, ctx, client,
		ws.MessageText, []byte("request"),
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText, []byte("request"),
	)

	stats := awaitLimit(
		t, ctx, done, TerminationMaxInputEvents,
	)

	if stats.TotalInputEvents() != 1 ||
		stats.TotalPublishedEvents() != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	if stats.UpstreamToDownstream.Stats.InputEvents != 0 {
		t.Fatal("unexpected upstream events")
	}
}
