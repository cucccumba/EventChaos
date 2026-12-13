package tls

import (
	"strings"
	"testing"
)

func TestValidateServer(t *testing.T) {
	got, err := ValidateServer(map[string]any{
		"cert_file": "server.pem",
		"key_file":  "server.key",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := ServerConfig{CertFile: "server.pem", KeyFile: "server.key"}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestValidateServerMutualTLS(t *testing.T) {
	got, err := ValidateServer(map[string]any{
		"cert_file":           "server.pem",
		"key_file":            "server.key",
		"client_ca_file":      "clients.pem",
		"require_client_cert": true,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := ServerConfig{
		CertFile: "server.pem", KeyFile: "server.key",
		ClientCAFile: "clients.pem", RequireClientCert: true,
	}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestValidateServerMissingCertificate(t *testing.T) {
	for _, missing := range []string{"cert_file", "key_file"} {
		t.Run(missing, func(t *testing.T) {
			parameters := map[string]any{"cert_file": "server.pem", "key_file": "server.key"}
			delete(parameters, missing)
			_, err := ValidateServer(parameters)
			if err == nil || !strings.Contains(err.Error(), missing) {
				t.Errorf("got error %v, want error naming missing %s", err, missing)
			}
		})
	}
}

func TestValidateServerMissingClientCA(t *testing.T) {
	_, err := ValidateServer(map[string]any{
		"cert_file":           "server.pem",
		"key_file":            "server.key",
		"require_client_cert": true,
	})
	if err == nil || !strings.Contains(err.Error(), "client_ca_file is required") {
		t.Errorf("got error %v, want missing client_ca_file error", err)
	}
}

func TestValidateServerUnknownParams(t *testing.T) {
	for name, value := range map[string]any{
		"ca_file": "ca.pem", "server_name": "broker.example", "insecure_skip_verify": true,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ValidateServer(map[string]any{
				"cert_file": "server.pem",
				"key_file":  "server.key",
				name:        value,
			})
			if err == nil || !strings.Contains(err.Error(), "unknown parameters: "+name) {
				t.Errorf("got error %v, want unknown parameter %s", err, name)
			}
		})
	}
}
