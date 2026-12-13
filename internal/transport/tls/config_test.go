package tls

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
)

func TestNewConfigDefaultSystemTrust(t *testing.T) {
	config, err := NewConfig(Options{})
	if err != nil {
		t.Fatal(err)
	}
	if config.RootCAs != nil {
		t.Error("expected nil RootCAs to select system trust")
	}
	if config.InsecureSkipVerify {
		t.Error("certificate verification is disabled by default")
	}
}

func TestNewConfigServerOptions(t *testing.T) {
	config, err := NewConfig(Options{ServerName: "broker.example", InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	if config.ServerName != "broker.example" {
		t.Errorf("ServerName = %q, want broker.example", config.ServerName)
	}
	if !config.InsecureSkipVerify {
		t.Error("InsecureSkipVerify = false, want true")
	}
}

func TestNewConfigMissingCA(t *testing.T) {
	_, err := NewConfig(Options{CAFile: filepath.Join(t.TempDir(), "missing.pem")})
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("expected missing CA file error, got %v", err)
	}
}

func TestNewConfigInvalidCA(t *testing.T) {
	path := filepath.Join(t.TempDir(), "invalid.pem")
	if err := os.WriteFile(path, []byte("invalid certificate"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewConfig(Options{CAFile: path}); err == nil {
		t.Error("accepted invalid CA certificate")
	}
}

func TestNewConfigCertificates(t *testing.T) {
	dir := t.TempDir()
	writePEM := func(name, kind string, data []byte) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	writeKey := func(name string, key any) string {
		t.Helper()
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return writePEM(name, "PRIVATE KEY", der)
	}

	fixture := tlsutil.NewCertificate(t, x509.ExtKeyUsageClientAuth)
	der := fixture.Certificate[0]
	certPath := writePEM("cert.pem", "CERTIFICATE", der)
	keyPath := writeKey("key.pem", fixture.PrivateKey)

	t.Run("custom CA loaded", func(t *testing.T) {
		config, err := NewConfig(Options{CAFile: certPath})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fixture.Leaf.Verify(x509.VerifyOptions{
			Roots:     config.RootCAs,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}); err != nil {
			t.Fatalf("custom CA is not trusted: %v", err)
		}
	})

	t.Run("client certificate and key loaded", func(t *testing.T) {
		config, err := NewConfig(Options{CertFile: certPath, KeyFile: keyPath})
		if err != nil {
			t.Fatal(err)
		}
		if len(config.Certificates) != 1 {
			t.Fatalf("got %d client certificates, want 1", len(config.Certificates))
		}
		pair := config.Certificates[0]
		if len(pair.Certificate) != 1 || !bytes.Equal(pair.Certificate[0], der) {
			t.Error("client certificate differs from fixture")
		}
		key, ok := pair.PrivateKey.(ed25519.PrivateKey)
		if !ok || !key.Equal(fixture.PrivateKey) {
			t.Error("client private key differs from fixture")
		}
	})

	other := tlsutil.NewCertificate(t, x509.ExtKeyUsageClientAuth)
	otherPath := writeKey("other-key.pem", other.PrivateKey)
	t.Run("mismatched certificate and key", func(t *testing.T) {
		if _, err := NewConfig(Options{CertFile: certPath, KeyFile: otherPath}); err == nil {
			t.Error("accepted mismatched certificate and key")
		}
	})
}
