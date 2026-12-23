package wsutil

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

// URL converts an httptest server's http or https URL to ws or wss.
func URL(server *httptest.Server) string {
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

// NewServer accepts WebSocket connections on loopback. The caller owns
// each connection it receives from the channel.
func NewServer(t testing.TB, protocols ...string) (string, <-chan *ws.Conn) {
	t.Helper()
	server, accepted := newServer(t, httptest.NewServer, protocols)
	return URL(server), accepted
}

// NewTLSServer also exposes the server certificate for client trust setup.
func NewTLSServer(t testing.TB) (*httptest.Server, <-chan *ws.Conn) {
	t.Helper()
	return newServer(t, httptest.NewTLSServer, nil)
}

func newServer(
	t testing.TB,
	start func(http.Handler) *httptest.Server,
	protocols []string,
) (*httptest.Server, <-chan *ws.Conn) {
	t.Helper()
	accepted := make(chan *ws.Conn, 1)
	server := start(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, &ws.AcceptOptions{Subprotocols: protocols})
		if err != nil {
			return
		}
		select {
		case accepted <- conn:
		default:
			_ = conn.CloseNow()
		}
	}))
	t.Cleanup(func() {
		server.Close()
		select {
		case conn := <-accepted:
			_ = conn.CloseNow()
		default:
		}
	})
	return server, accepted
}

// WaitForConn bounds the wait for a server-side connection by ctx.
func WaitForConn(t testing.TB, ctx context.Context, accepted <-chan *ws.Conn) *ws.Conn {
	t.Helper()
	select {
	case conn := <-accepted:
		return conn
	case <-ctx.Done():
		t.Fatalf("waiting for WebSocket connection: %v", context.Cause(ctx))
		return nil
	}
}

// NewEndpoint starts a server with a five-second context for dialing and I/O.
func NewEndpoint(t testing.TB) (context.Context, string, <-chan *ws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	url, accepted := NewServer(t)
	return ctx, url, accepted
}

// NewPair returns a connected client and peer and closes both at test cleanup.
func NewPair(t testing.TB) (context.Context, *ws.Conn, *ws.Conn) {
	t.Helper()
	ctx, url, accepted := NewEndpoint(t)
	client, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.CloseNow() })
	peer := WaitForConn(t, ctx, accepted)
	t.Cleanup(func() { _ = peer.CloseNow() })
	return ctx, client, peer
}
