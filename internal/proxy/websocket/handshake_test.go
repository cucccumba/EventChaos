package websocket

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func TestProxyOriginValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	upstreamURL, accepted := newTestUpstream(t)

	options := validOptions()

	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	options.Downstream.OriginPatterns = []string{
		"app.example.com",
	}

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := runProxyAsync(ctx, proxy)

	rejected, response, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{
			HTTPHeader: http.Header{
				"Origin": {"https://other.example.com"},
			},
		},
	)

	if rejected != nil {
		_ = rejected.CloseNow()
	}

	if err == nil {
		t.Fatal("unexpected successful cross-origin connection")
	}

	if response == nil ||
		response.StatusCode != http.StatusForbidden {
		t.Fatal("expected HTTP 403")
	}

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{
			HTTPHeader: http.Header{
				"Origin": {"https://app.example.com"},
			},
		},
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

	writeMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("allowed-origin"),
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText,
		[]byte("allowed-origin"),
	)

	stopChaosProxy(t, cancel, done)
}

func newSubprotocolUpstream(
	t *testing.T,
	protocols []string,
) (string, <-chan *ws.Conn) {
	t.Helper()

	accepted := make(chan *ws.Conn, 1)

	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				conn, err := ws.Accept(
					w,
					r,
					&ws.AcceptOptions{
						Subprotocols: protocols,
					},
				)
				if err != nil {
					return
				}

				select {
				case accepted <- conn:
				default:
					_ = conn.CloseNow()
				}
			},
		),
	)

	t.Cleanup(func() {
		server.Close()

		select {
		case conn := <-accepted:
			_ = conn.CloseNow()
		default:
		}
	})

	return "ws" + strings.TrimPrefix(
		server.URL,
		"http",
	), accepted
}

func TestProxySubprotocolPropagation(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	upstreamURL, accepted := newSubprotocolUpstream(
		t,
		[]string{"protocol-a", "protocol-b"},
	)

	options := validOptions()

	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	options.Downstream.Subprotocols = []string{
		"protocol-b",
		"protocol-a",
	}

	options.Downstream.RequireSubprotocol = true

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := runProxyAsync(ctx, proxy)

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{
			Subprotocols: []string{
				"protocol-a",
				"protocol-b",
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	if client.Subprotocol() != "protocol-b" {
		t.Fatal("unexpected downstream subprotocol")
	}

	var peer *ws.Conn

	select {
	case peer = <-accepted:
	case result := <-done:
		t.Fatalf("proxy failed: %v", result.err)
	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

	if peer.Subprotocol() != client.Subprotocol() {
		t.Fatal("subprotocol mismatch")
	}

	writeMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("protocol-message"),
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText,
		[]byte("protocol-message"),
	)

	stopChaosProxy(t, cancel, done)
}

func TestProxyRejectsSubprotocolMismatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	upstreamURL, _ := newSubprotocolUpstream(
		t,
		[]string{"protocol-b"},
	)

	options := validOptions()

	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	options.Downstream.Subprotocols = []string{
		"protocol-a",
	}

	options.Downstream.RequireSubprotocol = true

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := runProxyAsync(ctx, proxy)

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{
			Subprotocols: []string{"protocol-a"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	select {
	case result := <-done:
		if !errors.Is(
			result.err,
			ErrSubprotocolMismatch,
		) {
			t.Fatalf(
				"unexpected error: %v",
				result.err,
			)
		}

		if result.stats.SessionStarted {
			t.Fatal("session started with incompatible subprotocols")
		}

		if result.stats.Termination.Reason !=
			TerminationUpstreamConnectFailure {
			t.Fatal("unexpected termination reason")
		}

	case <-ctx.Done():
		t.Fatal("proxy did not terminate")
	}
}

func TestProxyRequiresSubprotocol(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	upstreamURL, accepted := newSubprotocolUpstream(
		t,
		[]string{"mqtt"},
	)

	options := validOptions()

	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	options.Downstream.Subprotocols = []string{"mqtt"}
	options.Downstream.RequireSubprotocol = true

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := runProxyAsync(ctx, proxy)

	for _, protocols := range [][]string{
		nil,
		{"unsupported"},
	} {
		conn, response, err := ws.Dial(
			ctx,
			proxy.URL(),
			&ws.DialOptions{
				Subprotocols: protocols,
			},
		)

		if conn != nil {
			_ = conn.CloseNow()
		}

		if err == nil {
			t.Fatal("client without supported protocol accepted")
		}

		if response == nil ||
			response.StatusCode != http.StatusBadRequest {
			t.Fatal("expected HTTP 400")
		}
	}

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{
			Subprotocols: []string{"mqtt"},
		},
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

	if peer.Subprotocol() != "mqtt" {
		t.Fatal("unexpected upstream protocol")
	}

	stopChaosProxy(t, cancel, done)
}
