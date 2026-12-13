package websocket

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"testing"
)

func TestIsRetryableWrappedCertificateErrors(t *testing.T) {
	for _, cause := range []error{
		&tls.CertificateVerificationError{Err: io.EOF},
		x509.UnknownAuthorityError{},
		x509.HostnameError{},
		x509.CertificateInvalidError{},
	} {
		if isRetryable(&net.OpError{Op: "dial", Err: cause}) {
			t.Errorf("unexpected retry for wrapped %T", cause)
		}
	}
}
