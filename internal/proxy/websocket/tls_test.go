package websocket

import (
	"crypto/tls"
	"crypto/x509"
	"testing"
)

func TestValidateUpstreamTLS(t *testing.T) {
	tests := []struct {
		name    string
		config  *tls.Config
		wantErr bool
	}{
		{
			name: "nil config",
		},
		{
			name:   "default config",
			config: &tls.Config{},
		},
		{
			name: "TLS 1.2",
			config: &tls.Config{
				MinVersion: tls.VersionTLS12,
			},
		},
		{
			name: "TLS 1.3",
			config: &tls.Config{
				MinVersion: tls.VersionTLS13,
			},
		},
		{
			name: "legacy minimum version",
			config: &tls.Config{
				MinVersion: tls.VersionTLS10,
			},
			wantErr: true,
		},
		{
			name: "legacy maximum version",
			config: &tls.Config{
				MaxVersion: tls.VersionTLS11,
			},
			wantErr: true,
		},
		{
			name: "invalid version range",
			config: &tls.Config{
				MinVersion: tls.VersionTLS13,
				MaxVersion: tls.VersionTLS12,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateUpstreamTLS(tt.config)

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"unexpected validation result: %v",
					err,
				)
			}
		})
	}
}

func TestPrepareUpstreamTLS(t *testing.T) {
	config := prepareUpstreamTLS(nil)

	if config == nil {
		t.Fatal("expected TLS configuration")
	}

	if config.MinVersion != tls.VersionTLS12 {
		t.Fatal("unexpected minimum TLS version")
	}

	if config.InsecureSkipVerify {
		t.Fatal("certificate verification disabled")
	}
}

func TestPrepareUpstreamTLSClonesConfig(
	t *testing.T,
) {
	original := &tls.Config{
		ServerName: "nms.example.com",
		RootCAs:    x509.NewCertPool(),
	}

	result := prepareUpstreamTLS(original)

	if result == original {
		t.Fatal("TLS configuration is shared")
	}

	if result.RootCAs == original.RootCAs {
		t.Fatal("root CA pool is shared")
	}

	if original.MinVersion != 0 {
		t.Fatal("original configuration was modified")
	}

	if result.MinVersion != tls.VersionTLS12 {
		t.Fatal("secure default was not applied")
	}

	original.ServerName = "modified.example.com"

	if result.ServerName != "nms.example.com" {
		t.Fatal("server name is shared")
	}
}

func TestUpstreamRejectsTLSConfigForPlainWebSocket(
	t *testing.T,
) {
	options := validOptions()

	options.Upstream.URL =
		"ws://localhost:9090/events"

	options.Upstream.TLSConfig = &tls.Config{}

	if err := options.Validate(); err == nil {
		t.Fatal("expected TLS validation error")
	}
}

func TestPrepareDownstreamTLS(t *testing.T) {
	if prepareDownstreamTLS(nil) != nil {
		t.Fatal("nil config must not enable TLS")
	}

	config := prepareDownstreamTLS(
		&tls.Config{},
	)

	if config.MinVersion != tls.VersionTLS12 {
		t.Fatal("unexpected minimum TLS version")
	}

	if len(config.NextProtos) != 1 ||
		config.NextProtos[0] != "http/1.1" {
		t.Fatal("unexpected ALPN protocols")
	}
}

func TestPrepareDownstreamTLSClonesConfig(
	t *testing.T,
) {
	original := &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  x509.NewCertPool(),
		NextProtos: []string{"h2"},
	}

	result := prepareDownstreamTLS(original)

	if result == original {
		t.Fatal("TLS config is shared")
	}

	if result.ClientCAs == original.ClientCAs {
		t.Fatal("client CA pool is shared")
	}

	if result.ClientAuth != original.ClientAuth {
		t.Fatal("client authentication policy was lost")
	}

	if original.MinVersion != 0 {
		t.Fatal("original TLS config was modified")
	}

	if original.NextProtos[0] != "h2" {
		t.Fatal("original ALPN configuration was modified")
	}
}

func TestValidateDownstreamTLS(t *testing.T) {
	if err := validateDownstreamTLS(nil); err != nil {
		t.Fatal(err)
	}

	if err := validateDownstreamTLS(
		&tls.Config{},
	); err == nil {
		t.Fatal("expected missing certificate error")
	}

	if err := validateDownstreamTLS(
		&tls.Config{
			MinVersion: tls.VersionTLS10,
		},
	); err == nil {
		t.Fatal("expected legacy TLS version error")
	}
}
