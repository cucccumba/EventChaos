package tls

import (
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	tests := []struct {
		name       string
		parameters map[string]any
		want       Config
	}{
		{"defaults", nil, Config{}},
		{"server authentication", map[string]any{"ca_file": "ca.pem"}, Config{CAFile: "ca.pem"}},
		{"all fields", map[string]any{
			"ca_file": "ca.pem", "cert_file": "client.pem", "key_file": "client.key",
			"server_name": "broker.example", "insecure_skip_verify": true,
		}, Config{
			CAFile: "ca.pem", CertFile: "client.pem", KeyFile: "client.key",
			ServerName: "broker.example", InsecureSkipVerify: true,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Validate(tt.parameters)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestValidateRejectsInvalidParameters(t *testing.T) {
	tests := []struct {
		name       string
		parameters map[string]any
		wantError  string
	}{
		{"unknown parameter", map[string]any{"typo": true}, "unknown parameters: typo"},
		{"ca type", map[string]any{"ca_file": 1}, "ca_file must be a string"},
		{"cert type", map[string]any{"cert_file": 1}, "cert_file must be a string"},
		{"key type", map[string]any{"key_file": 1}, "key_file must be a string"},
		{"server name type", map[string]any{"server_name": 1}, "server_name must be a string"},
		{"skip verify type", map[string]any{"insecure_skip_verify": "true"}, "insecure_skip_verify must be a boolean"},
		{"blank ca", map[string]any{"ca_file": " \t"}, "ca_file must not contain only whitespace"},
		{"blank cert", map[string]any{"cert_file": " \t", "key_file": "key.pem"}, "cert_file must not contain only whitespace"},
		{"blank key", map[string]any{"cert_file": "cert.pem", "key_file": " \t"}, "key_file must not contain only whitespace"},
		{"blank server name", map[string]any{"server_name": " \t"}, "server_name must not contain only whitespace"},
		{"missing key", map[string]any{"cert_file": "cert.pem"}, "cert_file and key_file must be specified together"},
		{"missing cert", map[string]any{"key_file": "key.pem"}, "cert_file and key_file must be specified together"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Validate(tt.parameters)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Errorf("got error %v, want %q", err, tt.wantError)
			}
		})
	}
}
