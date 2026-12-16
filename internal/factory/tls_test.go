package factory

import (
	"testing"

	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
)

func TestBuildTLSWithoutConfiguration(t *testing.T) {
	client, err := buildClientTLS(nil)
	if err != nil {
		t.Fatal(err)
	}

	if client != nil {
		t.Fatal("unexpected client TLS configuration")
	}

	server, err := buildServerTLS(nil)
	if err != nil {
		t.Fatal(err)
	}

	if server != nil {
		t.Fatal("unexpected server TLS configuration")
	}
}

func TestBuildClientTLSSecureDefaults(t *testing.T) {
	config, err := buildClientTLS(
		&tlsconfig.Config{},
	)
	if err != nil {
		t.Fatal(err)
	}

	if config == nil {
		t.Fatal("missing TLS configuration")
	}

	if config.InsecureSkipVerify {
		t.Fatal("certificate verification disabled")
	}
}

func TestBuildClientTLSInsecureMode(t *testing.T) {
	config, err := buildClientTLS(
		&tlsconfig.Config{
			InsecureSkipVerify: true,
			ServerName:         "nms.example.com",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if !config.InsecureSkipVerify {
		t.Fatal("explicit insecure mode was ignored")
	}

	if config.ServerName != "nms.example.com" {
		t.Fatal("server name was not propagated")
	}
}
