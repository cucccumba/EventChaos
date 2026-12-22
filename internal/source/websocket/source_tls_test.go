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
	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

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
		SourceOptions: transport.SourceOptions{
			URL:            "wss" + strings.TrimPrefix(server.URL, "https"),
			MaxMessageSize: 1024,
		},
		TLSConfig: config,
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
	clientCert := tlsutil.NewCertificate(t, x509.ExtKeyUsageClientAuth)
	server := newTLSTestServer(t, tlsutil.TrustPool(clientCert))
	config := trustedServerConfig(server)
	config.Certificates = []tls.Certificate{clientCert}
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
