package session

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/engine"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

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
	)
	runCtx, cancel := context.WithCancelCause(ctx)
	cancel(context.Canceled)
	if err := s.Run(runCtx, cancel); err != context.Canceled {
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
