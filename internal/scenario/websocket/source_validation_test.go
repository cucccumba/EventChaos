package websocket

import (
	"reflect"
	"strings"
	"testing"
	"time"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestValidateWebSocketSourceDefaults(t *testing.T) {
	cfg, err := ValidateSource(
		map[string]any{
			"url": "ws://localhost:8080/events",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	expected := SourceConfig{
		SourceOptions: transport.SourceOptions{
			URL: "ws://localhost:8080/events",

			MaxMessageSize: 16 << 20,
			ReadBuffer:     transport.ReadBufferLimits{MaxEvents: 16, MaxBytes: 16 << 20},

			ConnectTimeout: 10 * time.Second,

			InitializationTimeout: 30 * time.Second,
			Reconnect:             transport.ReconnectOptions{InitialDelay: time.Second, MaxDelay: 30 * time.Second},
		},
	}

	if !reflect.DeepEqual(cfg, expected) {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestValidateWebSocketSourceCustom(t *testing.T) {
	cfg, err := ValidateSource(
		map[string]any{
			"url":              "wss://localhost/events",
			"max_message_size": 1024,
			"read_buffer":      map[string]any{"max_events": 256, "max_bytes": 4096},

			"headers": map[string]any{
				"Authorization": "Bearer test-token",
				"X-Client":      "EventChaos",
			},

			"connect_timeout":        "5s",
			"initialization_timeout": "15s",
			"reconnect": map[string]any{
				"enabled": true, "initial_delay": "100ms", "max_delay": "2s",
				"max_attempts": 3, "jitter": 0.25,
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	expected := SourceConfig{
		SourceOptions: transport.SourceOptions{
			URL:            "wss://localhost/events",
			MaxMessageSize: 1024,
			ReadBuffer:     transport.ReadBufferLimits{MaxEvents: 256, MaxBytes: 4096},

			ConnectTimeout:        5 * time.Second,
			InitializationTimeout: 15 * time.Second,
			Reconnect:             transport.ReconnectOptions{Enabled: true, InitialDelay: 100 * time.Millisecond, MaxDelay: 2 * time.Second, MaxAttempts: 3, Jitter: 0.25},
		},
		Headers: map[string]string{
			"Authorization": "Bearer test-token",
			"X-Client":      "EventChaos",
		},
	}

	if !reflect.DeepEqual(cfg, expected) {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestValidateWebSocketSourceInvalid(t *testing.T) {
	tests := []struct {
		name    string
		params  map[string]any
		wantErr string
	}{
		{
			name:    "missing URL",
			wantErr: "websocket URL is required",
		},
		{
			name: "invalid scheme",
			params: map[string]any{
				"url": "https://localhost/events",
			},
			wantErr: "ws or wss scheme",
		},
		{
			name: "missing host",
			params: map[string]any{
				"url": "ws:///events",
			},
			wantErr: "must contain a host",
		},
		{
			name: "invalid message size",
			params: map[string]any{
				"max_message_size": -1,
			},
			wantErr: "max_message_size must be positive",
		},
		{name: "invalid read buffer", params: map[string]any{"read_buffer": 1}, wantErr: "read_buffer must be a mapping"},
		{name: "zero count", params: map[string]any{"read_buffer": map[string]any{"max_events": 0}}, wantErr: "max_events must be positive"},
		{name: "negative bytes", params: map[string]any{"read_buffer": map[string]any{"max_bytes": -1}}, wantErr: "max_bytes must be positive"},
		{name: "unknown buffer setting", params: map[string]any{"read_buffer": map[string]any{"size": 4}}, wantErr: "unknown parameters"},
		{
			name: "invalid headers type",
			params: map[string]any{
				"headers": "invalid",
			},
			wantErr: "headers must be a mapping",
		},
		{
			name: "invalid header value type",
			params: map[string]any{
				"headers": map[string]any{
					"Authorization": 123,
				},
			},
			wantErr: "headers values must be strings",
		},
		{
			name: "negative connect timeout",
			params: map[string]any{
				"connect_timeout": "-1s",
			},
			wantErr: "connect_timeout must not be negative",
		},
		{
			name: "invalid initialization timeout",
			params: map[string]any{
				"initialization_timeout": "invalid",
			},
			wantErr: "invalid initialization_timeout",
		},
		{
			name:    "invalid reconnect mapping",
			params:  map[string]any{"reconnect": true},
			wantErr: "reconnect must be a mapping",
		},
		{
			name:    "invalid reconnect attempts",
			params:  map[string]any{"reconnect": map[string]any{"max_attempts": -1}},
			wantErr: "reconnect: max_attempts must not be negative",
		},
		{
			name:    "TLS with ws scheme",
			params:  map[string]any{"tls": map[string]any{}},
			wantErr: "TLS configuration requires wss scheme",
		},
		{
			name:    "invalid TLS mapping",
			params:  map[string]any{"url": "wss://localhost/events", "tls": true},
			wantErr: "tls must be a mapping",
		},
		{
			name:    "null TLS",
			params:  map[string]any{"url": "wss://localhost/events", "tls": nil},
			wantErr: "tls must be a mapping",
		},
		{
			name: "unknown parameter",
			params: map[string]any{
				"unknown": true,
			},
			wantErr: "unknown parameters",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params := map[string]any{}

			if tt.name != "missing URL" {
				params["url"] = "ws://localhost/events"
			}

			for key, value := range tt.params {
				params[key] = value
			}

			cfg, err := ValidateSource(params)

			if err == nil {
				t.Fatal("expected an error")
			}

			if !reflect.DeepEqual(cfg, SourceConfig{}) {
				t.Fatal("expected zero config")
			}

			if !strings.Contains(
				err.Error(),
				tt.wantErr,
			) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestValidateWebSocketSourceTLS(t *testing.T) {
	const url = "wss://localhost/events"

	t.Run("omitted", func(t *testing.T) {
		cfg, err := ValidateSource(map[string]any{"url": url})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.TLS != nil {
			t.Fatalf("expected nil TLS config, got %+v", cfg.TLS)
		}
	})

	t.Run("configured", func(t *testing.T) {
		cfg, err := ValidateSource(map[string]any{
			"url": url,
			"tls": map[string]any{"ca_file": "ca.pem"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.TLS == nil || cfg.TLS.CAFile != "ca.pem" {
			t.Fatalf("expected TLS config with ca_file ca.pem, got %+v", cfg.TLS)
		}
	})
}
