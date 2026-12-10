package websocket

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func newTestSource(t *testing.T, limit int64) (context.Context, *Source, *ws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)

	accepted := make(chan *ws.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err == nil {
			accepted <- conn
		}
	}))
	t.Cleanup(server.Close)
	source, err := New(ctx, Options{
		URL:            "ws" + strings.TrimPrefix(server.URL, "http"),
		MaxMessageSize: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { source.conn.CloseNow() })
	var peer *ws.Conn

	select {
	case peer = <-accepted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for server connection")
	}

	t.Cleanup(func() { peer.CloseNow() })
	return ctx, source, peer
}

func TestSourceNext(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	if err := peer.Write(ctx, ws.MessageText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := peer.Write(ctx, ws.MessageBinary, []byte{0x01, 0x02}); err != nil {
		t.Fatal(err)
	}

	expected := []struct {
		payload     []byte
		messageType string
	}{
		{[]byte("hello"), "text"},
		{[]byte{0x01, 0x02}, "binary"},
	}

	for _, want := range expected {
		got, err := source.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(got.Payload, want.payload) {
			t.Errorf(
				"payload = %v, want %v",
				got.Payload,
				want.payload,
			)
		}

		gotType := string(
			got.Headers[transport.MessageTypeHeader],
		)

		if gotType != want.messageType {
			t.Errorf(
				"message type = %s, want %s",
				gotType,
				want.messageType,
			)
		}
	}

	go peer.Close(ws.StatusNormalClosure, "")
	_, err := source.Next(ctx)

	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestSourceReadLimit(t *testing.T) {
	ctx, source, peer := newTestSource(t, 4)
	if err := peer.Write(ctx, ws.MessageText, []byte("12345")); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Next(ctx); !errors.Is(err, ws.ErrMessageTooBig) {
		t.Fatalf("Next() error = %v, want ErrMessageTooBig", err)
	}
}

func TestSourceCancellation(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := source.Next(readCtx)
		result <- err
	}()

	// The pong confirms Next is reading while the peer withholds application data.
	peer.CloseRead(ctx)
	if err := peer.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Next() error = %v, want context.Canceled", err)
		}
	case <-ctx.Done():
		t.Fatal("Next() stayed blocked after cancellation")
	}
}

func TestSourceUnexpectedClose(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	go peer.Close(ws.StatusInternalError, "server failure")
	_, err := source.Next(ctx)
	if errors.Is(err, io.EOF) || ws.CloseStatus(err) != ws.StatusInternalError {
		t.Fatalf("Next() error = %v, want internal-error close", err)
	}
}

func TestToEventRejectsInvalidType(t *testing.T) {
	if _, err := transport.ToEvent(ws.MessageType(0), nil); err == nil {
		t.Fatal("ToEvent() accepted an unsupported message type")
	}
}

func TestSourceAuthentication(t *testing.T) {
	server := httptest.NewServer(
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			if r.Header.Get("Authorization") != "Bearer test-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}

			if r.Header.Get("X-Tenant-ID") != "tenant-123" {
				w.WriteHeader(http.StatusForbidden)
				return
			}

			conn, err := ws.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer conn.CloseNow()

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)
			defer cancel()

			_ = conn.Write(
				ctx,
				ws.MessageText,
				[]byte("authenticated"),
			)
		}),
	)
	defer server.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	source, err := New(ctx, Options{
		URL:            "ws" + strings.TrimPrefix(server.URL, "http"),
		MaxMessageSize: 1024,
		Headers: http.Header{
			"Authorization": {"Bearer test-token"},
			"X-Tenant-ID":   {"tenant-123"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer source.conn.CloseNow()

	got, err := source.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if string(got.Payload) != "authenticated" {
		t.Fatalf("unexpected payload: %s", got.Payload)
	}
}

func TestSourceAuthenticationFailure(t *testing.T) {
	server := httptest.NewServer(
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			w.WriteHeader(http.StatusUnauthorized)
		}),
	)
	defer server.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	source, err := New(ctx, Options{
		URL:            "ws" + strings.TrimPrefix(server.URL, "http"),
		MaxMessageSize: 1024,
		Headers: http.Header{
			"Authorization": {"Bearer invalid-token"},
		},
	})

	if source != nil {
		source.conn.CloseNow()
		t.Fatal("expected nil source")
	}

	if !errors.Is(err, ws.ErrBadStatus) {
		t.Fatalf("expected ErrBadStatus, got %v", err)
	}
}

func newTLSTestServer(t *testing.T, clientCAs *x509.CertPool) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept websocket: %v", err)
			return
		}
		defer conn.CloseNow()
	}))
	if clientCAs != nil {
		server.TLS = &tls.Config{
			ClientAuth: tls.RequireAndVerifyClientCert,
			ClientCAs:  clientCAs,
		}
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

func dialTestTLS(t *testing.T, server *httptest.Server, config *tls.Config) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	source, err := New(ctx, Options{
		URL:            "wss" + strings.TrimPrefix(server.URL, "https"),
		MaxMessageSize: 1024,
		TLSConfig:      config,
	})
	if source != nil {
		defer source.conn.CloseNow()
		if err != nil {
			t.Fatalf("New returned both a source and an error: %v", err)
		}
	} else if err == nil {
		t.Fatal("New returned nil source without an error")
	}
	return err
}

func trustedServerConfig(server *httptest.Server) *tls.Config {
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	return &tls.Config{RootCAs: roots}
}

func TestSourceTLS(t *testing.T) {
	server := newTLSTestServer(t, nil)
	if err := dialTestTLS(t, server, trustedServerConfig(server)); err != nil {
		t.Fatal(err)
	}
}

func TestSourceTLSUntrustedCertificate(t *testing.T) {
	server := newTLSTestServer(t, nil)
	err := dialTestTLS(t, server, &tls.Config{RootCAs: x509.NewCertPool()})
	var unknownCA x509.UnknownAuthorityError
	if !errors.As(err, &unknownCA) {
		t.Fatalf("New() error = %v, want unknown certificate authority", err)
	}
}

func TestSourceTLSInsecureSkipVerify(t *testing.T) {
	server := newTLSTestServer(t, nil)
	config := &tls.Config{RootCAs: x509.NewCertPool(), InsecureSkipVerify: true}
	if err := dialTestTLS(t, server, config); err != nil {
		t.Fatal(err)
	}
}

func TestSourceMutualTLS(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AddCert(cert)
	server := newTLSTestServer(t, clientCAs)
	config := trustedServerConfig(server)
	config.Certificates = []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: private}}
	if err := dialTestTLS(t, server, config); err != nil {
		t.Fatal(err)
	}
}

func TestSourceMutualTLSMissingCertificate(t *testing.T) {
	server := newTLSTestServer(t, x509.NewCertPool())
	if err := dialTestTLS(t, server, trustedServerConfig(server)); err == nil {
		t.Fatal("New accepted a connection without a required client certificate")
	}
}

func TestSourceInitializationPreservesPendingEvents(t *testing.T) {
	server := httptest.NewServer(
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			conn, err := ws.Accept(w, r, nil)
			if err != nil {
				t.Errorf("accept websocket: %v", err)
				return
			}
			defer conn.CloseNow()

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)
			defer cancel()

			messageType, payload, err := conn.Read(ctx)
			if err != nil {
				t.Errorf("read subscription: %v", err)
				return
			}

			if messageType != ws.MessageText ||
				string(payload) != "subscribe" {
				t.Error("unexpected subscription message")
				return
			}

			for _, message := range []string{
				"event-1",
				"event-2",
				"ack",
				"event-3",
			} {
				if err := conn.Write(
					ctx,
					ws.MessageText,
					[]byte(message),
				); err != nil {
					t.Errorf("write message: %v", err)
					return
				}
			}

			_ = conn.Close(ws.StatusNormalClosure, "")
		}),
	)
	defer server.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	source, err := New(ctx, Options{
		URL:            "ws" + strings.TrimPrefix(server.URL, "http"),
		MaxMessageSize: 1024,

		Initialization: transport.InitializationOptions{
			MaxPendingEvents: 10,
			MaxPendingBytes:  1024,

			Steps: []transport.InitializationStep{
				{
					Message: transport.InitialMessage{
						Type:    ws.MessageText,
						Payload: []byte("subscribe"),
					},
					Matcher: transport.ExactMatcher{
						Expected: []byte("ack"),
					},
					ResponseTimeout: time.Second,
				},
			},
		},
	})

	if err != nil {
		t.Fatal(err)
	}
	defer source.conn.CloseNow()

	for _, want := range []string{
		"event-1",
		"event-2",
		"event-3",
	} {
		got, err := source.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if string(got.Payload) != want {
			t.Fatalf(
				"payload = %s, want %s",
				got.Payload,
				want,
			)
		}
	}

	if _, err := source.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}
