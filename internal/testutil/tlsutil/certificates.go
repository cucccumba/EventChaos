package tlsutil

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"net/http/httptest"
	"testing"
	"time"
)

func NewCertificate(
	t testing.TB,
	usage x509.ExtKeyUsage,
) tls.Certificate {
	t.Helper()

	public, private, err := ed25519.GenerateKey(
		rand.Reader,
	)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),

		KeyUsage: x509.KeyUsageDigitalSignature,

		ExtKeyUsage: []x509.ExtKeyUsage{
			usage,
		},

		DNSNames: []string{
			"localhost",
		},

		IPAddresses: []net.IP{
			net.ParseIP("127.0.0.1"),
			net.ParseIP("::1"),
		},
	}

	der, err := x509.CreateCertificate(
		rand.Reader,
		template,
		template,
		public,
		private,
	)
	if err != nil {
		t.Fatal(err)
	}

	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}

	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  private,
		Leaf:        leaf,
	}
}

// ServerRootCAs trusts the certificate of a local TLS test server.
func ServerRootCAs(server *httptest.Server) *x509.CertPool {
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	return roots
}

func TrustPool(
	certificates ...tls.Certificate,
) *x509.CertPool {
	pool := x509.NewCertPool()

	for _, certificate := range certificates {
		pool.AddCert(certificate.Leaf)
	}

	return pool
}
