package websocket

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
)

func TestSinkTLS(t *testing.T) {
	certificate := tlsutil.NewCertificate(
		t,
		x509.ExtKeyUsageServerAuth,
	)

	options := DefaultOptions()
	options.ListenAddress = "127.0.0.1:0"

	options.TLSConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		Certificates: []tls.Certificate{
			certificate,
		},
	}

	sink, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs: tlsutil.TrustPool(
					certificate,
				),
			},
		},
	}
	defer client.CloseIdleConnections()

	conn, _, err := ws.Dial(
		ctx,
		sink.URL(),
		&ws.DialOptions{
			HTTPClient: client,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	if err := sink.WaitForClient(ctx); err != nil {
		t.Fatal(err)
	}

	if err := sink.Publish(ctx, event.Event{
		Payload: []byte("secure event"),
	}); err != nil {
		t.Fatal(err)
	}

	expectText(
		t,
		ctx,
		conn,
		"secure event",
	)
}

func TestSinkMutualTLS(t *testing.T) {
	serverCert := tlsutil.NewCertificate(
		t,
		x509.ExtKeyUsageServerAuth,
	)

	clientCert := tlsutil.NewCertificate(
		t,
		x509.ExtKeyUsageClientAuth,
	)

	options := DefaultOptions()
	options.ListenAddress = "127.0.0.1:0"

	options.TLSConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,

		Certificates: []tls.Certificate{
			serverCert,
		},

		ClientAuth: tls.RequireAndVerifyClientCert,

		ClientCAs: tlsutil.TrustPool(
			clientCert,
		),
	}

	sink, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs: tlsutil.TrustPool(
					serverCert,
				),

				Certificates: []tls.Certificate{
					clientCert,
				},
			},
		},
	}

	defer client.CloseIdleConnections()

	conn, _, err := ws.Dial(
		ctx,
		sink.URL(),
		&ws.DialOptions{
			HTTPClient: client,
		},
	)

	if err != nil {
		t.Fatal(err)
	}

	defer conn.CloseNow()

	if err := sink.WaitForClient(ctx); err != nil {
		t.Fatal(err)
	}
}

func startConfiguredSink(t *testing.T, options Options) *Sink {
	t.Helper()
	options.ListenAddress = "127.0.0.1:0"
	sink, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	return sink
}

func serverTLSOptions(t *testing.T) Options {
	t.Helper()
	options := DefaultOptions()
	options.TLSConfig = &tls.Config{
		Certificates: []tls.Certificate{tlsutil.NewCertificate(t, x509.ExtKeyUsageServerAuth)},
	}
	return options
}

func TestSinkTLSUntrustedCertificate(t *testing.T) {
	sink := startConfiguredSink(t, serverTLSOptions(t))
	err := dialTestTLS(t, sink, &tls.Config{RootCAs: tlsutil.TrustPool()})
	var unknownAuthority x509.UnknownAuthorityError
	if !errors.As(err, &unknownAuthority) {
		t.Fatalf("TLS handshake returned %v, want unknown authority", err)
	}
}

func dialTestTLS(t *testing.T, sink *Sink, config *tls.Config) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dialer := tls.Dialer{Config: config}
	conn, err := dialer.DialContext(ctx, "tcp", sink.Addr().String())
	if err == nil {
		_ = conn.Close()
	}
	return err
}

func TestSinkMutualTLSMissingCertificate(t *testing.T) {
	testRejectedClientCertificate(t, nil)
}

func TestSinkMutualTLSUntrustedCertificate(t *testing.T) {
	cert := tlsutil.NewCertificate(t, x509.ExtKeyUsageClientAuth)
	testRejectedClientCertificate(t, &cert)
}

func testRejectedClientCertificate(t *testing.T, cert *tls.Certificate) {
	t.Helper()
	options := serverTLSOptions(t)
	options.TLSConfig.ClientAuth = tls.RequireAndVerifyClientCert
	options.TLSConfig.ClientCAs = tlsutil.TrustPool(tlsutil.NewCertificate(t, x509.ExtKeyUsageClientAuth))
	sink := startConfiguredSink(t, options)

	// TLS 1.2 delivers the server's rejection during the client handshake.
	client := &tls.Config{
		MaxVersion: tls.VersionTLS12,
		RootCAs:    tlsutil.TrustPool(options.TLSConfig.Certificates...),
	}
	if cert != nil {
		client.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return cert, nil
		}
	}
	err := dialTestTLS(t, sink, client)
	var alert *net.OpError
	if !errors.As(err, &alert) || alert.Op != "remote error" {
		t.Fatalf("TLS handshake returned %v, want a server TLS alert", err)
	}
}

func TestSinkTLSHandshakeTimeout(t *testing.T) {
	options := serverTLSOptions(t)
	options.ReadHeaderTimeout = 50 * time.Millisecond
	sink := startConfiguredSink(t, options)
	conn, err := net.DialTimeout("tcp", sink.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var buf [1]byte
	if _, err := conn.Read(buf[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("idle TLS connection read returned %v, want EOF", err)
	}
}

func dialWithOrigin(t *testing.T, sink *Sink) (*ws.Conn, *http.Response, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return ws.Dial(ctx, sink.URL(), &ws.DialOptions{
		HTTPHeader: http.Header{"Origin": {"https://app.example.test"}},
	})
}

func TestSinkRejectInvalidOrigin(t *testing.T) {
	sink, _ := newTestSink(t)
	conn, resp, err := dialWithOrigin(t, sink)
	if err == nil {
		conn.CloseNow()
		t.Fatal("accepted cross-origin connection")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin handshake returned %v, want HTTP 403", err)
	}
}

func TestSinkAllowConfiguredOrigin(t *testing.T) {
	options := DefaultOptions()
	options.OriginPatterns = []string{"*.example.test"}
	sink := startConfiguredSink(t, options)
	conn, _, err := dialWithOrigin(t, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
}

func TestSinkInvalidOriginPatterns(t *testing.T) {
	for _, pattern := range []string{"[", "app.[a-"} {
		options := DefaultOptions()
		options.OriginPatterns = []string{pattern}
		if err := options.Validate(); err == nil {
			t.Errorf("accepted invalid origin pattern %q", pattern)
		}
	}
}

func TestSinkURL(t *testing.T) {
	for scheme, options := range map[string]Options{"ws": DefaultOptions(), "wss": serverTLSOptions(t)} {
		options.Path = "/custom"
		sink := startConfiguredSink(t, options)
		want := scheme + "://" + sink.Addr().String() + options.Path
		if got := sink.URL(); got != want {
			t.Errorf("URL() = %q, want %q", got, want)
		}
	}
}
