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
	options.Upstream.URL = "wss" +
		strings.TrimPrefix(server.URL, "https")

	options.Upstream.TLSConfig = &tls.Config{
		RootCAs: testServerRootCAs(server),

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
