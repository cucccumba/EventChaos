package websocket

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/scenario/matcher"
)

func TestInitializationDefaults(t *testing.T) {
	cfg, err := validateInitialization(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxPendingEvents != 1000 || cfg.MaxPendingBytes != 16*1024*1024 || len(cfg.Steps) != 0 {
		t.Fatalf("unexpected initialization defaults: %+v", cfg)
	}
}

func TestInitializationOrderedSteps(t *testing.T) {
	response := map[string]any{"type": "exact", "expected": "ok"}
	cfg, err := validateInitialization(map[string]any{
		"max_pending_events": 2,
		"max_pending_bytes":  128,
		"steps": []any{
			map[string]any{"message": map[string]any{"payload": "hello"}},
			map[string]any{"message": map[string]any{"payload": "login"}, "response": response},
			map[string]any{"message": map[string]any{"payload": "subscribe"}, "response": response, "response_timeout": "250ms"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := InitializationConfig{
		MaxPendingEvents: 2,
		MaxPendingBytes:  128,
		Steps: []InitializationStepConfig{
			{Message: MessageConfig{Type: MessageText, Payload: []byte("hello")}},
			{
				Message:         MessageConfig{Type: MessageText, Payload: []byte("login")},
				Response:        &ResponseMatcherConfig{matcher.ExactMatcherConfig{Expected: []byte("ok")}, nil},
				ResponseTimeout: 5 * time.Second,
			},
			{
				Message:         MessageConfig{Type: MessageText, Payload: []byte("subscribe")},
				Response:        &ResponseMatcherConfig{matcher.ExactMatcherConfig{Expected: []byte("ok")}, nil},
				ResponseTimeout: 250 * time.Millisecond,
			},
		},
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestInitializationInvalid(t *testing.T) {
	tests := []struct {
		name    string
		params  map[string]any
		wantErr string
	}{
		{"zero event limit", map[string]any{"max_pending_events": 0}, "max_pending_events must be positive"},
		{"negative event limit", map[string]any{"max_pending_events": -1}, "max_pending_events must be positive"},
		{"zero byte limit", map[string]any{"max_pending_bytes": 0}, "max_pending_bytes must be positive"},
		{"negative byte limit", map[string]any{"max_pending_bytes": -1}, "max_pending_bytes must be positive"},
		{"timeout without matcher", map[string]any{
			"steps": []any{map[string]any{"message": map[string]any{"payload": "hello"}, "response_timeout": "1s"}},
		}, "steps[0]: response_timeout requires response"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := validateInitialization(tt.params)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestValidateSourceInvalidNestedTLS(t *testing.T) {
	_, err := ValidateSource(map[string]any{
		"url": "wss://localhost/events",
		"tls": map[string]any{"cert_file": "cert.pem"},
	})
	const want = "tls: cert_file and key_file must be specified together"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("got %v, want error containing %q", err, want)
	}
}
