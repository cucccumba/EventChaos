package websocket

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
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

// Hold the upstream HTTP request before upgrade until the test releases it.
func proxyDuringDial(t *testing.T, ctx context.Context) (
	client *ws.Conn, release chan struct{}, canceled <-chan struct{},
	accepted <-chan *ws.Conn, done <-chan proxyRunResult,
) {
	t.Helper()
	started := make(chan struct{})
	release = make(chan struct{})
	requestCanceled := make(chan struct{})
	peers := make(chan *ws.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
			peer, err := ws.Accept(w, r, nil)
			if err == nil {
				peers <- peer
			}
		case <-r.Context().Done():
			close(requestCanceled)
		}
	}))
	t.Cleanup(server.Close)
	options := validOptions()
	options.Downstream.ListenAddress = "127.0.0.1:0"
	options.Upstream.URL = "ws" + strings.TrimPrefix(server.URL, "http")
	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	done = runProxyAsync(ctx, proxy)
	client, _, err = ws.Dial(ctx, proxy.URL(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.CloseNow() })
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("upstream handshake did not start")
	}
	return client, release, requestCanceled, peers, done
}

func TestProxyDownstreamPingDuringUpstreamDial(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, release, _, accepted, _ := proxyDuringDial(t, ctx)
	writeMessage(t, ctx, client, ws.MessageText, []byte("first"))
	writeMessage(t, ctx, client, ws.MessageText, []byte("second"))
	client.CloseRead(ctx)
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("ping during upstream handshake: %v", err)
	}
	close(release)
	select {
	case peer := <-accepted:
		defer peer.CloseNow()
		assertMessage(t, ctx, peer, ws.MessageText, []byte("first"))
		assertMessage(t, ctx, peer, ws.MessageText, []byte("second"))
	case <-ctx.Done():
		t.Fatal("upstream handshake did not finish")
	}
}

func TestProxyDownstreamDisconnectCancelsUpstreamDial(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, _, canceled, _, done := proxyDuringDial(t, ctx)
	writeMessage(t, ctx, client, ws.MessageText, []byte("queued"))
	if err := client.CloseNow(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("upstream request survived downstream disconnect")
	}
	select {
	case result := <-done:
		term := result.stats.Termination
		if result.err == nil || result.stats.SessionStarted || term.Phase != PhaseUpstreamConnect ||
			term.Operation != OperationRead || term.Endpoint != EndpointDownstream {
			t.Fatalf("unexpected termination %+v, error %v", term, result.err)
		}
	case <-ctx.Done():
		t.Fatal("proxy did not stop")
	}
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
		_, err := proxy.Run(ctx, 0, 0)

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
		_, err := proxy.Run(ctx, 0, 0)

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
		_, err := proxy.Run(ctx, 0, 0)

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

func TestProxyUpstreamAuthentication(t *testing.T) {
	const token = "Bearer test-token"
	const apiKey = "test-api-key"

	accepted := make(chan *ws.Conn, 1)

	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != token ||
					r.Header.Get("X-API-Key") != apiKey {
					http.Error(
						w,
						"unauthorized",
						http.StatusUnauthorized,
					)
					return
				}

				conn, err := ws.Accept(w, r, nil)
				if err != nil {
					return
				}

				accepted <- conn
			},
		),
	)
	defer server.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	options := validOptions()

	options.Upstream.URL = "ws" +
		strings.TrimPrefix(server.URL, "http")

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.Upstream.Headers = http.Header{
		"Authorization": {token},
		"X-API-Key":     {apiKey},
	}

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	// Original options must not affect Proxy.
	options.Upstream.Headers.Set(
		"Authorization",
		"modified-token",
	)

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

	case result := <-done:
		t.Fatalf(
			"upstream connection failed: %v",
			result.err,
		)

	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

	payload := []byte("authenticated-event")

	writeMessage(
		t, ctx, peer,
		ws.MessageText, payload,
	)

	assertMessage(
		t, ctx, client,
		ws.MessageText, payload,
	)

	stopChaosProxy(t, cancel, done)
}

func TestProxyRejectsUpstreamRedirect(t *testing.T) {
	var redirectedRequests atomic.Int64

	target := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				redirectedRequests.Add(1)

				w.WriteHeader(
					http.StatusUnauthorized,
				)
			},
		),
	)
	defer target.Close()

	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer downstream" {
					t.Error("redirecting upstream did not receive forwarded authorization")
				}
				http.Redirect(
					w,
					r,
					target.URL,
					http.StatusFound,
				)
			},
		),
	)
	defer server.Close()

	options := validOptions()

	options.Upstream.URL = "ws" +
		strings.TrimPrefix(server.URL, "http")

	options.Upstream.ForwardHeaders = []string{"Authorization"}
	options.Upstream.Headers = http.Header{
		"X-API-Key": {"secret-api-key"},
	}

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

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

	done := runProxyAsync(ctx, proxy)

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{HTTPHeader: http.Header{
			"Authorization": {"Bearer downstream"},
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	select {
	case result := <-done:
		var dialErr *transport.DialError

		if !errors.As(result.err, &dialErr) {
			t.Fatalf(
				"expected DialError, got %v",
				result.err,
			)
		}

		if dialErr.StatusCode != http.StatusFound {
			t.Fatalf(
				"unexpected status: %d",
				dialErr.StatusCode,
			)
		}

		if redirectedRequests.Load() != 0 {
			t.Fatal("upstream redirect was followed")
		}

		if strings.Contains(
			result.err.Error(),
			"secret-api-key",
		) {
			t.Fatal("credentials leaked")
		}

	case <-ctx.Done():
		t.Fatal("proxy did not terminate")
	}
}
