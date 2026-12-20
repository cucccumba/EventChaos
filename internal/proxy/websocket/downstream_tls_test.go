package websocket

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestProxyDownstreamTLS(t *testing.T) {
	for _, secureUpstream := range []bool{
		false,
		true,
	} {
		name := "wss_to_ws"

		if secureUpstream {
			name = "wss_to_wss"
		}

		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				5*time.Second,
			)
			defer cancel()

			options := validOptions()

			options.Downstream.ListenAddress =
				"127.0.0.1:0"

			serverCertificate, roots :=
				newTestServerCertificate(t)

			options.Downstream.TLSConfig = &tls.Config{
				Certificates: []tls.Certificate{
					serverCertificate,
				},
			}

			var accepted <-chan *ws.Conn

			if secureUpstream {
				server, connections :=
					newTestTLSUpstream(t)

				options.Upstream.URL =
					"wss" + strings.TrimPrefix(
						server.URL,
						"https",
					)

				options.Upstream.TLSConfig = &tls.Config{
					RootCAs: testServerRootCAs(server),
				}

				accepted = connections
			} else {
				options.Upstream.URL, accepted =
					newTestUpstream(t)
			}

			proxy, err := New(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer proxy.Close()

			if !strings.HasPrefix(
				proxy.URL(),
				"wss://",
			) {
				t.Fatal("expected secure proxy URL")
			}

			done := runProxyAsync(ctx, proxy)

			httpClient := transport.NewHTTPClient(
				&tls.Config{
					RootCAs: roots,
				},
			)
			defer httpClient.CloseIdleConnections()

			client, _, err := ws.Dial(
				ctx,
				proxy.URL(),
				&ws.DialOptions{
					HTTPClient: httpClient,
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
					"proxy failed: %v",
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
				[]byte{1, 2, 255},
			)

			assertMessage(
				t, ctx, client,
				ws.MessageBinary,
				[]byte{1, 2, 255},
			)

			stopChaosProxy(t, cancel, done)
		})
	}
}

func TestProxyDownstreamMutualTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	serverCertificate, serverRoots :=
		newTestServerCertificate(t)

	clientCertificate, clientRoots :=
		newTestClientCertificate(t)

	untrustedCertificate, _ :=
		newTestClientCertificate(t)

	upstreamURL, accepted :=
		newTestUpstream(t)

	options := validOptions()

	options.Upstream.URL = upstreamURL

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.Downstream.TLSConfig = &tls.Config{
		Certificates: []tls.Certificate{
			serverCertificate,
		},

		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  clientRoots,
	}

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := runProxyAsync(ctx, proxy)

	invalidConfigs := []*tls.Config{
		{
			RootCAs: serverRoots,
		},
		{
			RootCAs: serverRoots,

			Certificates: []tls.Certificate{
				untrustedCertificate,
			},
		},
		{
			RootCAs: x509.NewCertPool(),

			Certificates: []tls.Certificate{
				clientCertificate,
			},
		},
	}

	for i, config := range invalidConfigs {
		httpClient := transport.NewHTTPClient(config)

		conn, _, err := ws.Dial(
			ctx,
			proxy.URL(),
			&ws.DialOptions{
				HTTPClient: httpClient,
			},
		)

		if conn != nil {
			_ = conn.CloseNow()
		}

		httpClient.CloseIdleConnections()

		if err == nil {
			t.Fatalf(
				"invalid TLS config %d was accepted",
				i,
			)
		}

		select {
		case result := <-done:
			t.Fatalf(
				"invalid client terminated proxy: %v",
				result.err,
			)
		default:
		}
	}

	// None of the rejected clients should
	// have triggered an upstream connection.
	select {
	case peer := <-accepted:
		_ = peer.CloseNow()
		t.Fatal("rejected client triggered upstream dial")

	default:
	}

	httpClient := transport.NewHTTPClient(
		&tls.Config{
			RootCAs: serverRoots,

			Certificates: []tls.Certificate{
				clientCertificate,
			},
		},
	)
	defer httpClient.CloseIdleConnections()

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		&ws.DialOptions{
			HTTPClient: httpClient,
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
			"proxy failed: %v",
			result.err,
		)

	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}

	defer peer.CloseNow()

	writeMessage(
		t, ctx, client,
		ws.MessageText,
		[]byte("authenticated-client"),
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText,
		[]byte("authenticated-client"),
	)

	stopChaosProxy(t, cancel, done)
}

func TestProxyCloseDuringDownstreamTLSHandshake(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	certificate, _ :=
		newTestServerCertificate(t)

	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.Downstream.ReadHeaderTimeout =
		30 * time.Second

	options.Downstream.TLSConfig = &tls.Config{
		Certificates: []tls.Certificate{
			certificate,
		},
	}

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	accepted := make(chan struct{})
	proxy.server.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			close(accepted)
		}
	}
	done := runProxyAsync(ctx, proxy)

	var dialer net.Dialer

	conn, err := dialer.DialContext(
		ctx,
		"tcp",
		proxy.Addr().String(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Send an incomplete TLS record.
	// Do not finish the TLS handshake.
	_, err = conn.Write([]byte{
		0x16, 0x03, 0x01, 0x00, 0x10,
	})
	if err != nil {
		t.Fatal(err)
	}

	// New binds the listener before Run starts serving it.
	select {
	case <-accepted:
	case <-ctx.Done():
		t.Fatal("server did not accept the TLS connection")
	}

	closeDone := make(chan error, 1)

	go func() {
		closeDone <- proxy.Close()
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}

	case <-ctx.Done():
		t.Fatal("Close blocked during TLS handshake")
	}

	select {
	case result := <-done:
		if result.stats.SessionStarted {
			t.Fatal("session must not start")
		}

		if result.stats.Termination.Reason !=
			TerminationProxyClosed {
			t.Fatalf(
				"unexpected termination: %+v",
				result.stats.Termination,
			)
		}

	case <-ctx.Done():
		t.Fatal("Run blocked during TLS handshake")
	}
}

func TestProxyURLRemainsStableAfterStart(t *testing.T) {
	for _, secure := range []bool{false, true} {
		name := "ws"

		if secure {
			name = "wss"
		}

		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				5*time.Second,
			)
			defer cancel()

			upstreamURL, accepted :=
				newTestUpstream(t)

			options := validOptions()

			options.Upstream.URL = upstreamURL
			options.Downstream.ListenAddress =
				"127.0.0.1:0"

			var clientTLS *tls.Config

			if secure {
				certificate, roots :=
					newTestServerCertificate(t)

				options.Downstream.TLSConfig =
					&tls.Config{
						Certificates: []tls.Certificate{
							certificate,
						},
					}

				clientTLS = &tls.Config{
					RootCAs: roots,
				}
			}

			proxy, err := New(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer proxy.Close()

			initialURL := proxy.URL()

			done := runProxyAsync(ctx, proxy)

			httpClient :=
				transport.NewHTTPClient(clientTLS)

			defer httpClient.CloseIdleConnections()

			client, _, err := ws.Dial(
				ctx,
				initialURL,
				&ws.DialOptions{
					HTTPClient: httpClient,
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

			if proxy.URL() != initialURL {
				t.Fatalf(
					"proxy URL changed after start: %q -> %q",
					initialURL,
					proxy.URL(),
				)
			}

			stopChaosProxy(t, cancel, done)

			if proxy.URL() != initialURL {
				t.Fatal("proxy URL changed after shutdown")
			}
		})
	}
}
