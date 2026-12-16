package websocket

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func newTestTLSUpstream(
	t *testing.T,
) (*httptest.Server, <-chan *ws.Conn) {
	t.Helper()

	accepted := make(chan *ws.Conn, 1)

	server := httptest.NewTLSServer(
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

	return server, accepted
}

func testServerRootCAs(
	server *httptest.Server,
) *x509.CertPool {
	roots := x509.NewCertPool()

	roots.AddCert(server.Certificate())

	return roots
}

func TestProxyUpstreamTLS(t *testing.T) {
	server, accepted := newTestTLSUpstream(t)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	options := validOptions()

	options.Upstream.URL = "wss" +
		strings.TrimPrefix(server.URL, "https")

	options.Upstream.TLSConfig = &tls.Config{
		RootCAs: testServerRootCAs(server),
	}

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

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
			"upstream TLS connection failed: %v",
			result.err,
		)

	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

	writeMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("request"),
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText,
		[]byte("request"),
	)

	writeMessage(
		t, ctx, peer,
		ws.MessageBinary,
		[]byte{0x00, 0xAB, 0xFF},
	)

	assertMessage(
		t, ctx, client,
		ws.MessageBinary,
		[]byte{0x00, 0xAB, 0xFF},
	)

	stopChaosProxy(t, cancel, done)
}

func TestProxyRejectsInvalidUpstreamCertificate(
	t *testing.T,
) {
	server, _ := newTestTLSUpstream(t)

	tests := []struct {
		name   string
		config *tls.Config
	}{
		{
			name: "untrusted certificate",
			config: &tls.Config{
				RootCAs: x509.NewCertPool(),
			},
		},
		{
			name: "server name mismatch",
			config: &tls.Config{
				RootCAs: testServerRootCAs(server),

				ServerName: "upstream.invalid",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				5*time.Second,
			)
			defer cancel()

			options := validOptions()

			options.Upstream.URL = "wss" +
				strings.TrimPrefix(
					server.URL,
					"https",
				)

			options.Upstream.TLSConfig = tt.config

			options.Downstream.ListenAddress =
				"127.0.0.1:0"

			proxy, err := New(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer proxy.Close()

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

			select {
			case result := <-done:
				if result.err == nil {
					t.Fatal("expected TLS error")
				}

				var certErr *tls.CertificateVerificationError

				if !errors.As(result.err, &certErr) {
					t.Fatalf(
						"expected certificate verification error, got %v",
						result.err,
					)
				}

				if result.stats.SessionStarted {
					t.Fatal("session must not start")
				}

				if result.stats.Termination.Reason !=
					TerminationUpstreamConnectFailure {
					t.Fatalf(
						"unexpected termination: %+v",
						result.stats.Termination,
					)
				}

			case <-ctx.Done():
				t.Fatal("proxy did not terminate")
			}
		})
	}
}

func TestProxyUpstreamMutualTLS(t *testing.T) {
	certificate, clientRoots :=
		newTestClientCertificate(t)

	accepted := make(chan *ws.Conn, 1)

	server := httptest.NewUnstartedServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				if r.TLS == nil ||
					len(r.TLS.VerifiedChains) == 0 {
					http.Error(
						w,
						"client certificate required",
						http.StatusUnauthorized,
					)
					return
				}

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

	server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,

		ClientAuth: tls.RequireAndVerifyClientCert,

		ClientCAs: clientRoots,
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

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	options := validOptions()

	options.Upstream.URL = "wss" +
		strings.TrimPrefix(server.URL, "https")

	options.Upstream.TLSConfig = &tls.Config{
		RootCAs: testServerRootCAs(server),

		Certificates: []tls.Certificate{
			certificate,
		},
	}

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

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
			"mTLS handshake failed: %v",
			result.err,
		)

	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

	writeMessage(
		t, ctx, peer,
		ws.MessageText,
		[]byte("mtls-event"),
	)

	assertMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("mtls-event"),
	)

	stopChaosProxy(t, cancel, done)
}

func TestProxyRejectsInvalidUpstreamClientCertificate(
	t *testing.T,
) {
	_, clientRoots := newTestClientCertificate(t)

	untrustedCertificate, _ :=
		newTestClientCertificate(t)

	server := httptest.NewUnstartedServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				t.Error(
					"HTTP handler reached without trusted client certificate",
				)

				w.WriteHeader(http.StatusUnauthorized)
			},
		),
	)

	server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  clientRoots,
	}

	server.StartTLS()
	defer server.Close()

	tests := []struct {
		name         string
		certificates []tls.Certificate
	}{
		{
			name: "missing certificate",
		},
		{
			name: "untrusted certificate",
			certificates: []tls.Certificate{
				untrustedCertificate,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				5*time.Second,
			)
			defer cancel()

			options := validOptions()

			options.Upstream.URL = "wss" +
				strings.TrimPrefix(
					server.URL,
					"https",
				)

			options.Upstream.TLSConfig =
				&tls.Config{
					RootCAs: testServerRootCAs(server),

					Certificates: tt.certificates,
				}

			options.Downstream.ListenAddress =
				"127.0.0.1:0"

			proxy, err := New(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer proxy.Close()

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

			select {
			case result := <-done:
				if result.err == nil {
					t.Fatal("expected mTLS failure")
				}

				if result.stats.SessionStarted {
					t.Fatal("unexpected active session")
				}

				if result.stats.Termination.Reason !=
					TerminationUpstreamConnectFailure {
					t.Fatalf(
						"unexpected termination: %+v",
						result.stats.Termination,
					)
				}

			case <-ctx.Done():
				t.Fatal("proxy did not terminate")
			}
		})
	}
}

func TestProxyUpstreamInsecureTLS(t *testing.T) {
	server, accepted := newTestTLSUpstream(t)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	options := validOptions()

	options.Upstream.URL = "wss" +
		strings.TrimPrefix(server.URL, "https")

	options.Upstream.TLSConfig = &tls.Config{
		InsecureSkipVerify: true,

		RootCAs: x509.NewCertPool(),

		ServerName: "invalid.example.com",
	}

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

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
			"insecure TLS connection failed: %v",
			result.err,
		)

	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

	payload := []byte("insecure-tls-event")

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
