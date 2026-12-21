package websocket

import (
	"reflect"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestValidateSinkDefaults(t *testing.T) {
	got, err := ValidateSink(nil)
	if err != nil {
		t.Fatal(err)
	}
	want := SinkConfig{
		SinkOptions: transport.SinkOptions{
			ServerOptions: transport.ServerOptions{
				ListenAddress:     "127.0.0.1:8080",
				Path:              "/events",
				AcceptTimeout:     30 * time.Second,
				WriteTimeout:      10 * time.Second,
				ReadHeaderTimeout: 5 * time.Second,
			},
			MaxIncomingMessageSize: 16 << 10,
			DefaultMessageType:     ws.MessageText,
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestValidateSinkCustomOptions(t *testing.T) {
	got, err := ValidateSink(map[string]any{
		"listen_address":            "[::1]:0",
		"path":                      "/stream",
		"accept_timeout":            "0s",
		"write_timeout":             "250ms",
		"read_header_timeout":       "2s",
		"max_incoming_message_size": 4096,
		"default_message_type":      "binary",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := SinkConfig{
		SinkOptions: transport.SinkOptions{
			ServerOptions: transport.ServerOptions{
				ListenAddress:     "[::1]:0",
				Path:              "/stream",
				AcceptTimeout:     0,
				WriteTimeout:      250 * time.Millisecond,
				ReadHeaderTimeout: 2 * time.Second,
			},
			MaxIncomingMessageSize: 4096,
			DefaultMessageType:     ws.MessageBinary,
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestValidateSinkTLS(t *testing.T) {
	got, err := ValidateSink(map[string]any{"tls": map[string]any{
		"cert_file":           "server.pem",
		"key_file":            "server.key",
		"client_ca_file":      "clients.pem",
		"require_client_cert": true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := &tlsconfig.ServerConfig{
		CertFile: "server.pem", KeyFile: "server.key",
		ClientCAFile: "clients.pem", RequireClientCert: true,
	}
	if !reflect.DeepEqual(got.TLS, want) {
		t.Fatalf("got TLS %+v, want %+v", got.TLS, want)
	}
	requireSinkParamError(t, "tls", true, "tls must be a mapping")
	requireSinkParamError(t, "tls", map[string]any{"cert_file": "server.pem"}, "tls: cert_file and key_file are required")
}

func TestValidateSinkInvalidOptions(t *testing.T) {
	tests := []struct {
		name, key string
		value     any
		wantErr   string
	}{
		{"missing port", "listen_address", "localhost", "host:port"},
		{"nonnumeric port", "listen_address", ":http", "invalid listen port"},
		{"negative port", "listen_address", ":-1", "invalid listen port"},
		{"port overflow", "listen_address", ":65536", "invalid listen port"},
		{"relative path", "path", "events", "invalid websocket path"},
		{"query in path", "path", "/events?q=1", "invalid websocket path"},
		{"invalid duration", "accept_timeout", "soon", "invalid accept_timeout"},
		{"negative accept timeout", "accept_timeout", "-1ms", "accept_timeout must not be negative"},
		{"negative write timeout", "write_timeout", "-1ms", "write_timeout must not be negative"},
		{"zero header timeout", "read_header_timeout", "0s", "read_header_timeout must be positive"},
		{"zero message limit", "max_incoming_message_size", 0, "max_incoming_message_size must be positive"},
		{"unsupported message type", "default_message_type", "ping", "default_message_type must be text or binary"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireSinkParamError(t, tt.key, tt.value, tt.wantErr)
		})
	}
}

func TestValidateSinkOriginPatterns(t *testing.T) {
	got, err := ValidateSink(map[string]any{"origin_patterns": []any{"localhost", "*.example.org"}})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"localhost", "*.example.org"}
	if !reflect.DeepEqual(got.OriginPatterns, want) {
		t.Fatalf("got origin patterns %q, want %q", got.OriginPatterns, want)
	}
	requireSinkParamError(t, "origin_patterns", []any{42}, "origin_patterns[0] must be a string")
	requireSinkParamError(t, "origin_patterns", []any{""}, "origin pattern 0 must not be empty")
	requireSinkParamError(t, "origin_patterns", []any{"bad host"}, "origin pattern 0 contains whitespace")
	requireSinkParamError(t, "origin_patterns", []any{"localhost", "["}, "invalid origin pattern 1")
}

func TestValidateSinkUnknownParams(t *testing.T) {
	requireSinkParamError(t, "write_timout", "2s", "unknown parameters: write_timout")
}

func requireSinkParamError(t *testing.T, key string, value any, want string) {
	t.Helper()
	_, err := ValidateSink(map[string]any{key: value})
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("ValidateSink with %s=%v returned %v, want error containing %q", key, value, err, want)
	}
}
