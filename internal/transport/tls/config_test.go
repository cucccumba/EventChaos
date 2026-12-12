package tls

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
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
	newKey := func(name string) (ed25519.PrivateKey, string) {
		t.Helper()
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return key, writePEM(name, "PRIVATE KEY", der)
	}

	key, keyPath := newKey("key.pem")
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	certPath := writePEM("cert.pem", "CERTIFICATE", der)

	t.Run("custom CA loaded", func(t *testing.T) {
		config, err := NewConfig(Options{CAFile: certPath})
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cert.Verify(x509.VerifyOptions{Roots: config.RootCAs}); err != nil {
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
		if !key.Equal(pair.PrivateKey) {
			t.Error("client private key differs from fixture")
		}
	})

	_, otherPath := newKey("other-key.pem")
	t.Run("mismatched certificate and key", func(t *testing.T) {
		if _, err := NewConfig(Options{CertFile: certPath, KeyFile: otherPath}); err == nil {
			t.Error("accepted mismatched certificate and key")
		}
	})
}
