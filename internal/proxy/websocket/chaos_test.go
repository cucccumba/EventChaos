package websocket

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
	"github.com/cucccumba/eventchaos/internal/transform/drop"
	"github.com/cucccumba/eventchaos/internal/transform/duplicate"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
	"github.com/cucccumba/eventchaos/internal/transform/sync_delay"
)

func newChaosProxy(
	t *testing.T,
	ctx context.Context,
	modify func(*Options),
) (*ws.Conn, *ws.Conn, <-chan proxyRunResult) {
	t.Helper()

	return newLimitedChaosProxy(t, ctx, modify, 0, 0)
}

func newLimitedChaosProxy(t *testing.T, ctx context.Context, modify func(*Options), maxInput, maxPublished uint64) (*ws.Conn, *ws.Conn, <-chan proxyRunResult) {
	t.Helper()

	upstreamURL, accepted := newTestUpstream(t)

	options := validOptions()

	options.Seed = 42
	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	if modify != nil {
		modify(&options)
	}

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = proxy.Close()
	})

	done := make(chan proxyRunResult, 1)
	go func() {
		stats, err := proxy.Run(ctx, maxInput, maxPublished)
		done <- proxyRunResult{stats: stats, err: err}
	}()

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = client.CloseNow()
	})

	var peer *ws.Conn

	select {
	case peer = <-accepted:

	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}

	t.Cleanup(func() {
		_ = peer.CloseNow()
	})

	// Accept can complete before the proxy finishes dialing. Closing the
	// client during that window cancels the dial instead of draining a session.
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		proxy.mu.Lock()
		ready := proxy.session != nil
		proxy.mu.Unlock()
		if ready {
			return client, peer, done
		}
		select {
		case <-ticker.C:
		case result := <-done:
			t.Fatalf("proxy stopped before session startup: %+v, err %v", result.stats.Termination, result.err)
		case <-ctx.Done():
			t.Fatalf("waiting for proxy session: %v", ctx.Err())
		}
	}
}

func stopChaosProxy(
	t *testing.T,
	cancel context.CancelFunc,
	done <-chan proxyRunResult,
) ProxyStats {
	t.Helper()

	cancel()

	select {
	case result := <-done:
		if !errors.Is(
			result.err,
			context.Canceled,
		) {
			t.Fatalf(
				"unexpected run error: %v",
				result.err,
			)
		}

		return result.stats

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}

	return ProxyStats{}
}

func writeMessage(
	t *testing.T,
	ctx context.Context,
	conn *ws.Conn,
	kind ws.MessageType,
	payload []byte,
) {
	t.Helper()

	if err := conn.Write(
		ctx,
		kind,
		payload,
	); err != nil {
		t.Fatal(err)
	}
}

func TestProxyDirectionalDuplicate(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	client, peer, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.UpstreamToDownstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					tr, err := duplicate.New(1, seed)
					if err != nil {
						return nil, err
					}

					return []engine.PipelineStep{{Transformer: tr}}, nil
				}
		},
	)

	request := []byte("subscribe")

	writeMessage(
		t, ctx, client,
		ws.MessageText, request,
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText, request,
	)

	notification := []byte{0x00, 0xAB, 0xFF}

	writeMessage(
		t, ctx, peer,
		ws.MessageBinary, notification,
	)

	for i := 0; i < 2; i++ {
		assertMessage(
			t, ctx, client,
			ws.MessageBinary, notification,
		)
	}

	stats := stopChaosProxy(
		t, cancel, done,
	)

	assertEngineStats(
		t,
		stats.DownstreamToUpstream.Stats,
		1,
	)

	upstream := stats.UpstreamToDownstream.Stats

	if upstream.InputEvents != 1 ||
		upstream.PublishedEvents != 2 {
		t.Fatalf("unexpected stats: %+v", upstream)
	}

	if len(upstream.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	tr := upstream.Transformers[0]

	if tr.Name != "duplicate" ||
		tr.AddedEvents != 1 ||
		tr.InputEvents != 1 ||
		tr.OutputEvents != 2 {
		t.Fatalf("unexpected transformer stats: %+v", tr)
	}
}

type observedTransformer struct {
	engine.Transformer

	processed chan struct{}
}

func (t *observedTransformer) Apply(
	ctx context.Context,
	ev event.Event,
) ([]event.Event, error) {
	result, err := t.Transformer.Apply(ctx, ev)

	select {
	case t.processed <- struct{}{}:
	case <-ctx.Done():
	}

	return result, err
}

func TestProxyDirectionalDrop(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	processed := make(chan struct{}, 1)

	client, peer, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.DownstreamToUpstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					tr, err := drop.New(1, seed)
					if err != nil {
						return nil, err
					}

					return []engine.PipelineStep{{Transformer: &observedTransformer{
						Transformer: tr,
						processed:   processed,
					}}}, nil
				}
		},
	)

	writeMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("drop-me"),
	)

	select {
	case <-processed:
	case <-ctx.Done():
		t.Fatal("drop transformer was not executed")
	}

	response := []byte("notification")

	writeMessage(
		t, ctx, peer,
		ws.MessageText, response,
	)

	assertMessage(
		t, ctx, client,
		ws.MessageText, response,
	)

	stats := stopChaosProxy(t, cancel, done)

	downstream := stats.DownstreamToUpstream.Stats

	if downstream.InputEvents != 1 ||
		downstream.PublishedEvents != 0 {
		t.Fatalf("unexpected stats: %+v", downstream)
	}

	if len(downstream.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	tr := downstream.Transformers[0]

	if tr.RemovedEvents != 1 ||
		tr.OutputEvents != 0 ||
		tr.ApplyErrors != 0 {
		t.Fatalf("unexpected drop stats: %+v", tr)
	}

	assertEngineStats(
		t,
		stats.UpstreamToDownstream.Stats,
		1,
	)
}

func TestProxyInputLimitWithDroppedEvents(t *testing.T) {
	ctx := limitTestContext(t)

	client, _, done := newLimitedChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.DownstreamToUpstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					tr, err := drop.New(1, seed)
					if err != nil {
						return nil, err
					}

					return []engine.PipelineStep{{Transformer: tr}}, nil
				}
		},
		1,
		0,
	)

	writeMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("drop-me"),
	)

	stats := awaitLimit(t, ctx, done, TerminationMaxInputEvents)

	downstream := stats.DownstreamToUpstream.Stats

	if downstream.InputEvents != 1 ||
		downstream.PublishedEvents != 0 {
		t.Fatalf("unexpected stats: %+v", downstream)
	}

	if len(downstream.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	tr := downstream.Transformers[0]

	if tr.RemovedEvents != 1 ||
		tr.OutputEvents != 0 ||
		tr.ApplyErrors != 0 {
		t.Fatalf("unexpected drop stats: %+v", tr)
	}

	assertEngineStats(
		t,
		stats.UpstreamToDownstream.Stats,
		0,
	)
}

func readPayloads(
	t *testing.T,
	ctx context.Context,
	conn *ws.Conn,
	count int,
) []string {
	t.Helper()

	result := make([]string, 0, count)

	for i := 0; i < count; i++ {
		kind, payload, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if kind != ws.MessageText {
			t.Fatalf("unexpected message type: %v", kind)
		}

		result = append(result, string(payload))
	}

	return result
}

func TestProxyIndependentReorderBuffers(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	factory := func(
		seed int64,
	) ([]engine.PipelineStep, error) {
		tr, err := reorder.New(3, seed)
		if err != nil {
			return nil, err
		}

		return []engine.PipelineStep{{Transformer: tr}}, nil
	}

	client, peer, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.DownstreamToUpstream.PipelineStepFactory =
				factory

			o.UpstreamToDownstream.PipelineStepFactory =
				factory
		},
	)

	for _, payload := range []string{"A1", "A2"} {
		writeMessage(
			t, ctx, client,
			ws.MessageText, []byte(payload),
		)
	}

	writeMessage(
		t, ctx, peer,
		ws.MessageText, []byte("B1"),
	)

	writeMessage(
		t, ctx, client,
		ws.MessageText, []byte("A3"),
	)

	downstream := readPayloads(t, ctx, peer, 3)

	slices.Sort(downstream)

	if !slices.Equal(
		downstream,
		[]string{"A1", "A2", "A3"},
	) {
		t.Fatalf("unexpected downstream events: %v", downstream)
	}

	for _, payload := range []string{"B2", "B3"} {
		writeMessage(
			t, ctx, peer,
			ws.MessageText, []byte(payload),
		)
	}

	upstream := readPayloads(t, ctx, client, 3)

	slices.Sort(upstream)

	if !slices.Equal(
		upstream,
		[]string{"B1", "B2", "B3"},
	) {
		t.Fatalf("unexpected upstream events: %v", upstream)
	}

	stats := stopChaosProxy(t, cancel, done)

	for _, direction := range []DirectionStats{
		stats.DownstreamToUpstream,
		stats.UpstreamToDownstream,
	} {
		if direction.Stats.InputEvents != 3 ||
			direction.Stats.PublishedEvents != 3 {
			t.Fatalf("unexpected stats: %+v", direction)
		}

		if len(direction.Stats.Transformers) != 1 {
			t.Fatal("expected one transformer")
		}

		if direction.Stats.Transformers[0].BufferedEvents != 0 {
			t.Fatal("reorder buffer is not empty")
		}
	}
}

type startedTransformer struct {
	engine.Transformer

	started chan struct{}
}

func (t *startedTransformer) Apply(
	ctx context.Context,
	ev event.Event,
) ([]event.Event, error) {
	select {
	case t.started <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	return t.Transformer.Apply(ctx, ev)
}

func TestProxySyncDelayIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	const delay = 2 * time.Second

	started := make(chan struct{}, 1)

	client, peer, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.DownstreamToUpstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					tr, err := sync_delay.New(
						1, delay, delay, seed,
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

	request := []byte("delayed-request")

	requestStarted := time.Now()

	writeMessage(
		t, ctx, client,
		ws.MessageText, request,
	)

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("delay transformer did not start")
	}

	response := []byte("immediate-notification")

	writeMessage(
		t, ctx, peer,
		ws.MessageText, response,
	)

	readCtx, stopRead := context.WithTimeout(
		ctx,
		time.Second,
	)

	assertMessage(
		t, readCtx, client,
		ws.MessageText, response,
	)

	stopRead()

	assertMessage(
		t, ctx, peer,
		ws.MessageText, request,
	)

	if time.Since(requestStarted) < delay {
		t.Fatal("message was not delayed")
	}

	stats := stopChaosProxy(t, cancel, done)

	downstream := stats.DownstreamToUpstream.Stats

	if len(downstream.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	if downstream.Transformers[0].DelayedEvents != 1 {
		t.Fatal("expected one delayed event")
	}

	assertEngineStats(
		t,
		stats.UpstreamToDownstream.Stats,
		1,
	)
}

func TestProxyPingDuringTransformation(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	started := make(chan struct{}, 1)

	client, peer, done := newChaosProxy(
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
		[]byte("delayed-message"),
	)

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("transformer did not start")
	}

	client.CloseRead(ctx)
	peer.CloseRead(ctx)

	pingCtx, stopPing := context.WithTimeout(
		ctx,
		2*time.Second,
	)
	defer stopPing()

	if err := client.Ping(pingCtx); err != nil {
		t.Fatalf("downstream ping failed: %v", err)
	}

	if err := peer.Ping(pingCtx); err != nil {
		t.Fatalf("upstream ping failed: %v", err)
	}

	stats := stopChaosProxy(t, cancel, done)

	downstream := stats.DownstreamToUpstream.Stats

	if downstream.InputEvents != 1 ||
		downstream.PublishedEvents != 0 {
		t.Fatalf("unexpected stats: %+v", downstream)
	}
}

func runDeterministicDuplicate(
	t *testing.T,
	seed int64,
) []string {
	t.Helper()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	client, peer, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.Seed = seed

			o.UpstreamToDownstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					tr, err := duplicate.New(0.5, seed)
					if err != nil {
						return nil, err
					}

					return []engine.PipelineStep{{Transformer: tr}}, nil
				}
		},
	)

	rng := rand.New(
		rand.NewSource(
			deriveDirectionalSeed(
				seed,
				UpstreamToDownstream,
			),
		),
	)

	var result []string

	const count = 32

	for i := 0; i < count; i++ {
		payload := fmt.Sprintf("event-%d", i)

		expectedCount := 1

		if rng.Float64() < 0.5 {
			expectedCount = 2
		}

		writeMessage(
			t, ctx, peer,
			ws.MessageText,
			[]byte(payload),
		)

		messages := readPayloads(
			t, ctx, client, expectedCount,
		)

		for _, received := range messages {
			if received != payload {
				t.Fatalf(
					"received %q, want %q",
					received,
					payload,
				)
			}
		}

		result = append(result, messages...)
	}

	stats := stopChaosProxy(t, cancel, done)

	upstream := stats.UpstreamToDownstream.Stats

	if upstream.InputEvents != count ||
		upstream.PublishedEvents != uint64(len(result)) {
		t.Fatalf("unexpected stats: %+v", upstream)
	}

	return result
}

func TestProxyDeterministicExecution(t *testing.T) {
	first := runDeterministicDuplicate(t, 42)
	second := runDeterministicDuplicate(t, 42)
	third := runDeterministicDuplicate(t, 43)

	if !slices.Equal(first, second) {
		t.Fatal("same seed produced different results")
	}

	if slices.Equal(first, third) {
		t.Fatal("selected different seeds produced identical results")
	}
}

type failingTransformer struct {
	err error
}

func (t *failingTransformer) Name() string {
	return "failing-transformer"
}

func (t *failingTransformer) Apply(
	ctx context.Context,
	ev event.Event,
) ([]event.Event, error) {
	return nil, t.err
}

func (t *failingTransformer) Flush(
	ctx context.Context,
) ([]event.Event, error) {
	return nil, ctx.Err()
}

func (t *failingTransformer) Metrics() metrics.TransformerMetrics {
	return metrics.TransformerMetrics{}
}

func TestProxyTransformerFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	expectedErr := errors.New("transformer failure")

	client, peer, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.UpstreamToDownstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					return []engine.PipelineStep{{Transformer: &failingTransformer{
						err: expectedErr,
					}}}, nil
				}
		},
	)

	writeMessage(
		t, ctx, peer,
		ws.MessageText,
		[]byte("fail-me"),
	)

	var result proxyRunResult

	select {
	case result = <-done:
	case <-ctx.Done():
		t.Fatal("proxy did not stop after transformer failure")
	}

	if !errors.Is(result.err, expectedErr) {
		t.Fatalf(
			"expected transformer error, got %v",
			result.err,
		)
	}

	stats := result.stats.UpstreamToDownstream.Stats

	if stats.InputEvents != 1 ||
		stats.PublishedEvents != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	if len(stats.Transformers) != 1 ||
		stats.Transformers[0].ApplyErrors != 1 {
		t.Fatal("expected one transformer apply error")
	}

	for _, conn := range []*ws.Conn{
		client,
		peer,
	} {
		_, _, err := conn.Read(ctx)

		if err == nil {
			t.Fatal("connection is still open")
		}
	}

	if ctx.Err() != nil {
		t.Fatal("connections did not close before deadline")
	}
}

func timedReorderFactory(timeout time.Duration) PipelineStepFactory {
	return func(seed int64) ([]engine.PipelineStep, error) {
		tr, err := reorder.NewWithFlushTimeout(3, seed, timeout)
		if err != nil {
			return nil, err
		}
		return []engine.PipelineStep{{Transformer: tr}}, nil
	}
}

func TestProxyIndependentTimedReorderBuffers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const upstreamTimeout = 100 * time.Millisecond
	client, peer, done := newChaosProxy(t, ctx, func(o *Options) {
		o.DownstreamToUpstream.PipelineStepFactory = timedReorderFactory(25 * time.Millisecond)
		o.UpstreamToDownstream.PipelineStepFactory = timedReorderFactory(upstreamTimeout)
	})

	writeMessage(t, ctx, client, ws.MessageText, []byte("A1"))
	start := time.Now()
	writeMessage(t, ctx, peer, ws.MessageText, []byte("B1"))
	assertMessage(t, ctx, peer, ws.MessageText, []byte("A1"))
	assertMessage(t, ctx, client, ws.MessageText, []byte("B1"))
	if elapsed := time.Since(start); elapsed < upstreamTimeout {
		t.Fatalf("B1 arrived after %v, before its %v flush timeout", elapsed, upstreamTimeout)
	}

	stats := stopChaosProxy(t, cancel, done)
	for name, direction := range map[string]DirectionStats{
		"downstream to upstream": stats.DownstreamToUpstream,
		"upstream to downstream": stats.UpstreamToDownstream,
	} {
		s := direction.Stats
		if s.InputEvents != 1 || s.PublishedEvents != 1 || s.Transformers[0].BufferedEvents != 0 {
			t.Errorf("%s: unexpected stats %+v", name, s)
		}
	}
}

func TestProxyTimedReorderFlushWithoutNewEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	factory := func(seed int64) ([]engine.PipelineStep, error) {
		tr, err := reorder.NewWithFlushTimeout(
			3,
			seed,
			50*time.Millisecond,
		)
		if err != nil {
			return nil, err
		}

		return []engine.PipelineStep{{Transformer: tr}}, nil
	}

	client, peer, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.DownstreamToUpstream.PipelineStepFactory = factory
		},
	)

	for _, payload := range []string{"A1", "A2"} {
		writeMessage(
			t, ctx, client,
			ws.MessageText, []byte(payload),
		)

		assertMessage(
			t, ctx, peer,
			ws.MessageText, []byte(payload),
		)
	}

	stats := stopChaosProxy(t, cancel, done)

	down := stats.DownstreamToUpstream

	if down.Stats.InputEvents != 2 ||
		down.Stats.PublishedEvents != 2 ||
		down.DiscardedReadEvents != 0 {
		t.Fatalf("unexpected stats: %+v", down)
	}

	if down.Stats.Transformers[0].BufferedEvents != 0 {
		t.Fatal("reorder buffer is not empty")
	}
}
