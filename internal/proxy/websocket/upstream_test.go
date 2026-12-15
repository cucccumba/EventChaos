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

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func newTestUpstream(
	t *testing.T,
) (string, <-chan *ws.Conn) {
	t.Helper()

	accepted := make(chan *ws.Conn, 1)

	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				conn, err := ws.Accept(w, r, nil)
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

func TestProxyConnectsUpstream(t *testing.T) {
	upstreamURL, accepted := newTestUpstream(t)

	options := validOptions()
	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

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

	done := make(chan error, 1)

	go func() {
		_, err := proxy.Run(ctx)

		done <- err
	}()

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

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected run error: %v", err)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}
}

func TestProxyUpstreamHandshakeFailure(t *testing.T) {
	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				http.Error(
					w,
					"unauthorized",
					http.StatusUnauthorized,
				)
			},
		),
	)
	defer server.Close()

	options := validOptions()

	options.Upstream.URL = "ws" +
		strings.TrimPrefix(server.URL, "http") +
		"/?token=secret-token"

	options.Downstream.ListenAddress = "127.0.0.1:0"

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

	done := make(chan error, 1)

	go func() {
		_, err := proxy.Run(ctx)

		done <- err
	}()

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	select {
	case err := <-done:
		var dialErr *transport.DialError

		if !errors.As(err, &dialErr) {
			t.Fatalf("expected DialError, got %v", err)
		}

		if dialErr.StatusCode != http.StatusUnauthorized {
			t.Fatalf(
				"unexpected status: %d",
				dialErr.StatusCode,
			)
		}

		if strings.Contains(err.Error(), "secret-token") {
			t.Fatal("upstream credentials leaked")
		}

	case <-ctx.Done():
		t.Fatal("proxy did not stop after upstream failure")
	}

	_, _, err = client.Read(ctx)

	if err == nil {
		t.Fatal("downstream connection is still open")
	}
}

func TestProxyCloseDuringUpstreamDial(t *testing.T) {
	dialStarted := make(chan struct{}, 1)

	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				select {
				case dialStarted <- struct{}{}:
				default:
				}

				<-r.Context().Done()
			},
		),
	)
	defer server.Close()

	options := validOptions()

	options.Upstream.URL = "ws" +
		strings.TrimPrefix(server.URL, "http")

	options.Upstream.ConnectTimeout = 30 * time.Second
	options.Downstream.ListenAddress = "127.0.0.1:0"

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

	done := make(chan error, 1)

	go func() {
		_, err := proxy.Run(ctx)

		done <- err
	}()

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	select {
	case <-dialStarted:
	case <-ctx.Done():
		t.Fatal("upstream dial did not start")
	}

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-done:
		if !errors.Is(err, ErrProxyClosed) {
			t.Fatalf(
				"expected ErrProxyClosed, got %v",
				err,
			)
		}

	case <-ctx.Done():
		t.Fatal("upstream dial was not cancelled")
	}
}
