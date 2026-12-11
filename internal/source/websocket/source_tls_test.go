package websocket

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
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
