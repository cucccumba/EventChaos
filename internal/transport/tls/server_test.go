package tls

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
)

func TestNewServerConfig(t *testing.T) {
	dir := t.TempDir()
	writePEM := func(name, kind string, der []byte) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	writeKey := func(name string, cert tls.Certificate) string {
		t.Helper()
		der, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
		if err != nil {
			t.Fatal(err)
		}
		return writePEM(name, "PRIVATE KEY", der)
	}
	server := tlsutil.NewCertificate(t, x509.ExtKeyUsageServerAuth)
	client := tlsutil.NewCertificate(t, x509.ExtKeyUsageClientAuth)
	certFile := writePEM("server.pem", "CERTIFICATE", server.Certificate[0])
	keyFile := writeKey("server.key", server)
	caFile := writePEM("client.pem", "CERTIFICATE", client.Certificate[0])

	t.Run("server certificate", func(t *testing.T) {
		cfg, err := NewServerConfig(ServerOptions{CertFile: certFile, KeyFile: keyFile})
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Certificates) != 1 {
			t.Fatalf("got %d certificates, want 1", len(cfg.Certificates))
		}
		got := cfg.Certificates[0]
		if len(got.Certificate) != 1 || !bytes.Equal(got.Certificate[0], server.Certificate[0]) || got.PrivateKey == nil {
			t.Error("expected the configured server certificate and private key")
		}
		if cfg.MinVersion != tls.VersionTLS12 || cfg.ClientAuth != tls.NoClientCert || cfg.ClientCAs != nil {
			t.Errorf("unexpected defaults: MinVersion=%d ClientAuth=%v ClientCAs=%v", cfg.MinVersion, cfg.ClientAuth, cfg.ClientCAs)
		}
	})
	t.Run("mutual TLS", func(t *testing.T) {
		cfg, err := NewServerConfig(ServerOptions{CertFile: certFile, KeyFile: keyFile, RequireClientCert: true, ClientCAFile: caFile})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.ClientAuth != tls.RequireAndVerifyClientCert || cfg.ClientCAs == nil || !cfg.ClientCAs.Equal(tlsutil.TrustPool(client)) {
			t.Error("expected verified client certificates using the configured client CA")
		}
	})

	missing := filepath.Join(dir, "missing.pem")
	for _, tc := range []struct {
		name                       string
		cert, key, ca              string
		requireClient, missingFile bool
	}{
		{name: "certificate omitted", key: keyFile},
		{name: "key omitted", cert: certFile},
		{name: "missing certificate file", cert: missing, key: keyFile, missingFile: true},
		{name: "missing key file", cert: certFile, key: missing, missingFile: true},
		{name: "mismatched key", cert: certFile, key: writeKey("client.key", client)},
		{name: "client CA omitted", cert: certFile, key: keyFile, requireClient: true},
		{name: "missing client CA file", cert: certFile, key: keyFile, ca: missing, requireClient: true, missingFile: true},
		{name: "invalid client CA", cert: certFile, key: keyFile, ca: keyFile, requireClient: true},
		{name: "client CA without client authentication", cert: certFile, key: keyFile, ca: caFile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := NewServerConfig(ServerOptions{CertFile: tc.cert, KeyFile: tc.key, ClientCAFile: tc.ca, RequireClientCert: tc.requireClient})
			if err == nil || cfg != nil {
				t.Fatal("expected an error and nil config")
			}
			if tc.missingFile && !errors.Is(err, os.ErrNotExist) {
				t.Errorf("expected missing file error, got %v", err)
			}
		})
	}
}

func TestValidateServerConfig(t *testing.T) {
	server := tlsutil.NewCertificate(t, x509.ExtKeyUsageServerAuth)
	certs := []tls.Certificate{server}
	for _, tc := range []struct {
		name    string
		cfg     *tls.Config
		wantErr bool
	}{
		{"TLS disabled", nil, false},
		{"server certificate", &tls.Config{Certificates: certs}, false},
		{"no certificates", &tls.Config{}, true},
		{"missing certificate data", &tls.Config{Certificates: []tls.Certificate{{PrivateKey: server.PrivateKey}}}, true},
		{"second certificate missing key", &tls.Config{Certificates: []tls.Certificate{server, {Certificate: server.Certificate}}}, true},
		{"mutual TLS", &tls.Config{Certificates: certs, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: tlsutil.TrustPool(server)}, false},
		{"missing client CA pool", &tls.Config{Certificates: certs, ClientAuth: tls.RequireAndVerifyClientCert}, true},
		{"optional client certificate", &tls.Config{Certificates: certs, ClientAuth: tls.RequestClientCert}, true},
		{"unverified client certificate", &tls.Config{Certificates: certs, ClientAuth: tls.RequireAnyClientCert}, true},
		{"optional verified client certificate", &tls.Config{Certificates: certs, ClientAuth: tls.VerifyClientCertIfGiven}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateServerConfig(tc.cfg); (err != nil) != tc.wantErr {
				t.Errorf("ValidateServerConfig() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
