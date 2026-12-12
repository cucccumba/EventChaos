package websocket

import (
	"reflect"
	"strings"
	"testing"
	"time"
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
		URL: "ws://localhost:8080/events",

		MaxMessageSize: DefaultWebSocketMaxMessageSize,

		ConnectTimeout: DefaultWebSocketConnectTimeout,

		InitializationTimeout: DefaultWebSocketInitializationTimeout,
		Reconnect:             ReconnectConfig{InitialDelay: DefaultReconnectInitialDelay, MaxDelay: DefaultReconnectMaxDelay},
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
		URL:            "wss://localhost/events",
		MaxMessageSize: 1024,

		Headers: map[string]string{
			"Authorization": "Bearer test-token",
			"X-Client":      "EventChaos",
		},

		ConnectTimeout:        5 * time.Second,
		InitializationTimeout: 15 * time.Second,
		Reconnect:             ReconnectConfig{Enabled: true, InitialDelay: 100 * time.Millisecond, MaxDelay: 2 * time.Second, MaxAttempts: 3, Jitter: 0.25},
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
