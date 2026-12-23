package websocket

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func newTestClientCertificate(
	t *testing.T,
) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(
		elliptic.P256(),
		rand.Reader,
	)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()

	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1),

		Subject: pkix.Name{
			CommonName: "EventChaos Test CA",
		},

		NotBefore: now.Add(-time.Hour),
		NotAfter:  now.Add(time.Hour),

		IsCA:                  true,
		BasicConstraintsValid: true,

		KeyUsage: x509.KeyUsageCertSign |
			x509.KeyUsageCRLSign,
	}

	caDER, err := x509.CreateCertificate(
		rand.Reader,
		ca,
		ca,
		&caKey.PublicKey,
		caKey,
	)
	if err != nil {
		t.Fatal(err)
	}

	caCertificate, err :=
		x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	clientKey, err := ecdsa.GenerateKey(
		elliptic.P256(),
		rand.Reader,
	)
	if err != nil {
		t.Fatal(err)
	}

	client := &x509.Certificate{
		SerialNumber: big.NewInt(2),

		Subject: pkix.Name{
			CommonName: "EventChaos Test Client",
		},

		NotBefore: now.Add(-time.Hour),
		NotAfter:  now.Add(time.Hour),

		KeyUsage: x509.KeyUsageDigitalSignature,

		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageClientAuth,
		},
	}

	clientDER, err := x509.CreateCertificate(
		rand.Reader,
		client,
		caCertificate,
		&clientKey.PublicKey,
		caKey,
	)
	if err != nil {
		t.Fatal(err)
	}

	certificate := tls.Certificate{
		Certificate: [][]byte{
			clientDER,
			caDER,
		},
		PrivateKey: clientKey,
	}

	roots := x509.NewCertPool()
	roots.AddCert(caCertificate)

	return certificate, roots
}

func newTestServerCertificate(
	t *testing.T,
) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	server := httptest.NewTLSServer(
		http.NotFoundHandler(),
	)

	defer server.Close()

	certificate := server.TLS.Certificates[0]

	roots := tlsutil.ServerRootCAs(server)

	return certificate, roots
}
