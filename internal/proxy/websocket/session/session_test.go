package session

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/engine"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestNormalCloseAfterInputLimit(t *testing.T) {
	s := &Session{budget: NewEventBudget(1, 0), drainTimeout: time.Second}
	s.budget.TryAdmit()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	reverseCtx, stopReverse := context.WithCancel(ctx)
	defer stopReverse()
	forward := newDirection(DownstreamToUpstream, nil, nil, time.Second, engine.NewPipeline(), s.budget)
	reverse := newDirection(UpstreamToDownstream, nil, nil, time.Second, engine.NewPipeline(), s.budget)
	s.startForwarder(ctx, forward, cancel)
	closeErr := ws.CloseError{Code: ws.StatusNormalClosure}
	s.finishRead(ctx, forward, closeErr, stopReverse, cancel)
	s.startForwarder(reverseCtx, reverse, cancel)
	s.workers.Wait()
	if cause := context.Cause(ctx); !errors.Is(cause, closeErr) {
		t.Fatalf("session cause = %v, want %v", cause, closeErr)
	}
}

func TestDirectionResultAggregatesDiscarded(t *testing.T) {
	d := &direction{
		discarded: transport.BufferStats{Events: 2, Bytes: 200},
		stats:     engine.Stats{DiscardedReadEvents: 1, DiscardedReadBytes: 100},
	}
	buffered := transport.BufferStats{Events: 3, Bytes: 300}
	want := transport.BufferStats{Events: 6, Bytes: 600}
	for call := 1; call <= 2; call++ {
		if got := d.result(buffered).Discarded; got != want {
			t.Fatalf("result() call %d: Discarded = %+v, want %+v", call, got, want)
		}
	}
}

func TestResultCopiesTransformerStats(t *testing.T) {
	makeDirection := func(count uint64) *direction {
		return &direction{stats: engine.Stats{
			Transformers: []engine.TransformerStats{{InputEvents: count}},
		}}
	}
	s := &Session{
		done:                 make(chan struct{}),
		downstreamToUpstream: makeDirection(3),
		upstreamToDownstream: makeDirection(5),
	}
	close(s.done)

	first := s.Result()
	first.DownstreamToUpstream.Stats.Transformers[0].InputEvents = 0
	first.UpstreamToDownstream.Stats.Transformers[0].InputEvents = 0

	next := s.Result()
	if got := next.DownstreamToUpstream.Stats.Transformers[0].InputEvents; got != 3 {
		t.Errorf("downstream to upstream input events = %d, want 3", got)
	}
	if got := next.UpstreamToDownstream.Stats.Transformers[0].InputEvents; got != 5 {
		t.Errorf("upstream to downstream input events = %d, want 5", got)
	}
}

func TestSessionReleasesResources(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	accepted := make(chan *ws.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept websocket: %v", err)
			return
		}
		accepted <- conn
	}))
	defer server.Close()
	client, _, err := ws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()
	var peer *ws.Conn
	select {
	case peer = <-accepted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer peer.CloseNow()

	limits := transport.ReadBufferLimits{MaxEvents: 1, MaxBytes: 1024}
	reader := transport.NewReader(limits)
	finished, finish := context.WithCancelCause(ctx)
	go func() { finish(reader.Run(client)) }()
	s := New(
		Peer{Conn: client, Reader: reader},
		Peer{Conn: peer, Reader: transport.NewReader(limits)},
		finished,
		time.Second,
		engine.NewPipeline(),
		engine.NewPipeline(),
		0,
		0,
	)
	runCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.Run(runCtx); err != context.Canceled {
		t.Fatalf("Run returned %v", err)
	}
	if s.downstream != nil ||
		s.upstream != nil {
		t.Fatal("session retained connections")
	}

	if s.downstreamReader != nil ||
		s.upstreamReader != nil {
		t.Fatal("session retained readers")
	}

	if s.downstreamToUpstream.executor != nil ||
		s.upstreamToDownstream.executor != nil {
		t.Fatal("session retained engines")
	}

	if s.downstreamFinished != nil {
		t.Fatal("session retained reader context")
	}
}
