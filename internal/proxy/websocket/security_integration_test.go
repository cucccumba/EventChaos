package websocket

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestProxyCombinedSecurity(t *testing.T) {
	const (
		protocol = "graphql-transport-ws"
		token    = "Bearer test-token"
		origin   = "https://app.example.com"
	)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	// Independent downstream identities.
	downstreamServerCert, downstreamServerRoots :=
		newTestServerCertificate(t)

	downstreamClientCert, downstreamClientRoots :=
		newTestClientCertificate(t)

	// Independent upstream client identity.
	upstreamClientCert, upstreamClientRoots :=
		newTestClientCertificate(t)

	accepted := make(chan *ws.Conn, 1)

	server := httptest.NewUnstartedServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				if r.TLS == nil ||
					len(r.TLS.VerifiedChains) == 0 {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}

				if r.Header.Get("Authorization") != token {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}

				if r.Header.Get("X-Application") !=
					"eventchaos" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}

				if r.Header.Get("Cookie") != "" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}

				conn, err := ws.Accept(
					w,
					r,
					&ws.AcceptOptions{
						Subprotocols: []string{
							protocol,
						},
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

	server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,

		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  upstreamClientRoots,
	}

	server.StartTLS()

	defer func() {
		server.Close()

		select {
		case conn := <-accepted:
			_ = conn.CloseNow()
		default:
		}
	}()

	options := validOptions()

	// Downstream TLS server configuration.
	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.Downstream.TLSConfig = &tls.Config{
		Certificates: []tls.Certificate{
			downstreamServerCert,
		},

		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  downstreamClientRoots,
	}

	options.Downstream.OriginPatterns =
		[]string{"app.example.com"}

	options.Downstream.Subprotocols =
		[]string{protocol}

	options.Downstream.RequireSubprotocol = true

	// Upstream TLS client configuration.
	options.Upstream.URL = wsutil.URL(server)

	options.Upstream.TLSConfig = &tls.Config{
		RootCAs: tlsutil.ServerRootCAs(server),

		Certificates: []tls.Certificate{
			upstreamClientCert,
		},
	}

	options.Upstream.ForwardHeaders = []string{
		"Authorization",
	}

	options.Upstream.Headers = http.Header{
		"X-Application": {"eventchaos"},
	}

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := runProxyAsync(ctx, proxy)

	httpClient := transport.NewHTTPClient(
		&tls.Config{
			RootCAs: downstreamServerRoots,

			Certificates: []tls.Certificate{
				downstreamClientCert,
			},
		},
	)
	defer httpClient.CloseIdleConnections()

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{
			HTTPClient: httpClient,

			HTTPHeader: http.Header{
				"Authorization": {token},
				"Origin":        {origin},
				"Cookie":        {"must-not-forward"},
			},

			Subprotocols: []string{
				protocol,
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

	case result := <-done:
		t.Fatalf(
			"combined security handshake failed: %v",
			result.err,
		)

	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

	if client.Subprotocol() != protocol {
		t.Fatal("unexpected downstream subprotocol")
	}

	if peer.Subprotocol() != protocol {
		t.Fatal("unexpected upstream subprotocol")
	}

	request := []byte("secure-request")
	response := []byte("secure-response")

	writeMessage(
		t, ctx, client,
		ws.MessageText, request,
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText, request,
	)

	writeMessage(
		t, ctx, peer,
		ws.MessageText, response,
	)

	assertMessage(
		t, ctx, client,
		ws.MessageText, response,
	)

	stats := stopChaosProxy(
		t, cancel, done,
	)

	if !stats.SessionStarted {
		t.Fatal("session was not started")
	}
}

func TestProxyRejectsOversizedHeaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	upstreamURL, accepted := wsutil.NewServer(t)

	options := validOptions()
	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"
	options.Downstream.MaxHeaderBytes = 1024

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := runProxyAsync(ctx, proxy)

	conn, response, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{
			HTTPHeader: http.Header{
				"X-Large": {
					strings.Repeat("a", 32*1024),
				},
			},
		},
	)

	if conn != nil {
		_ = conn.CloseNow()
	}

	if err == nil {
		t.Fatal("oversized headers were accepted")
	}

	if response == nil ||
		response.StatusCode !=
			http.StatusRequestHeaderFieldsTooLarge {
		t.Fatal("expected HTTP 431")
	}

	// A rejected request must not prevent
	// a subsequent valid WebSocket connection.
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
		t.Fatalf("proxy failed: %v", result.err)

	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

	stopChaosProxy(t, cancel, done)
}

func TestProxySecurityDefaults(t *testing.T) {
	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.Downstream.MaxHeaderBytes = 0
	options.Downstream.HandshakeWriteTimeout = 0

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	if proxy.server.MaxHeaderBytes !=
		transport.DefaultProxyMaxHeaderBytes {
		t.Fatal("unexpected header limit")
	}

	if proxy.server.WriteTimeout !=
		transport.DefaultProxyHandshakeWriteTimeout {
		t.Fatal("unexpected handshake timeout")
	}

	if !proxy.server.Protocols.HTTP1() {
		t.Fatal("HTTP/1.1 is disabled")
	}

	if proxy.server.Protocols.HTTP2() {
		t.Fatal("HTTP/2 is enabled")
	}

	if proxy.client.CheckRedirect == nil {
		t.Fatal("redirect policy is missing")
	}

	if err := proxy.client.CheckRedirect(nil, nil); err != http.ErrUseLastResponse {
		t.Fatal("upstream redirects are enabled")
	}

	if proxy.URL()[:5] != "ws://" {
		t.Fatal("unexpected default scheme")
	}
}
