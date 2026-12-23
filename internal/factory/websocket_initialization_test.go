package factory

import (
	"reflect"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
	config "github.com/cucccumba/eventchaos/internal/scenario/websocket"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestBuildWebSocketInitialization(t *testing.T) {
	jsonMatcher := func(expected string) matchconfig.JSONMatcherConfig {
		return matchconfig.JSONMatcherConfig{Conditions: []matchconfig.JSONConditionConfig{{Path: "ok", Expected: []byte(expected)}}}
	}
	tests := []struct {
		name            string
		messageType     config.MessageType
		wantType        ws.MessageType
		payload         string
		response        *config.ResponseMatcherConfig
		success, reject string
		textOnly        bool
	}{
		{"send only", config.MessageText, ws.MessageText, "hello", nil, "", "", false},
		{"exact", config.MessageText, ws.MessageText, "hello",
			&config.ResponseMatcherConfig{SuccessMatcher: matchconfig.ExactMatcherConfig{Expected: []byte("ready")}}, "ready", "", false},
		{"contains", config.MessageBinary, ws.MessageBinary, "\x00\xff",
			&config.ResponseMatcherConfig{SuccessMatcher: matchconfig.ContainsMatcherConfig{Expected: []byte("ack")}}, "acknowledged", "", false},
		{"regex", config.MessageText, ws.MessageText, "start",
			&config.ResponseMatcherConfig{SuccessMatcher: matchconfig.RegexMatcherConfig{Pattern: "^ok$"}}, "ok", "", true},
		{"json", config.MessageText, ws.MessageText, "subscribe",
			&config.ResponseMatcherConfig{SuccessMatcher: jsonMatcher("true")}, `{"ok":true}`, "", true},
		{"json with rejection", config.MessageText, ws.MessageText, "subscribe",
			&config.ResponseMatcherConfig{SuccessMatcher: jsonMatcher("true"), RejectMatcher: jsonMatcher("false")}, `{"ok":true}`, `{"ok":false}`, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := []byte(tt.payload)
			cfg := config.InitializationConfig{
				MaxPendingEvents: 2, MaxPendingBytes: 128,
				Steps: []config.InitializationStepConfig{{
					Message:  config.MessageConfig{Type: tt.messageType, Payload: payload},
					Response: tt.response, ResponseTimeout: time.Second,
				}},
			}
			got, err := buildWebSocketInitialization(cfg)
			if err != nil {
				t.Fatal(err)
			}
			payload[0]++
			if len(got.Steps) != 1 || got.MaxPendingBytes != 128 || got.MaxPendingEvents != 2 {
				t.Fatalf("unexpected options: %+v", got)
			}
			step := got.Steps[0]
			want := transport.InitialMessage{Type: tt.wantType, Payload: []byte(tt.payload)}
			if !reflect.DeepEqual(step.Message, want) || step.ResponseTimeout != time.Second {
				t.Fatalf("unexpected step: %+v", step)
			}
			check := func(name string, m transport.ResponseMatcher, match, miss string) {
				t.Helper()
				if match == "" {
					if m != nil {
						t.Errorf("unexpected %s matcher: %v", name, m)
					}
					return
				}
				if m == nil {
					t.Fatalf("missing %s matcher", name)
				}
				for _, tc := range []struct {
					kind    ws.MessageType
					payload string
					want    bool
				}{
					{ws.MessageText, match, true},
					{ws.MessageBinary, match, !tt.textOnly},
					{ws.MessageText, miss, false},
				} {
					ok, err := m.Match(tc.kind, []byte(tc.payload))
					if err != nil || ok != tc.want {
						t.Errorf("%s.Match(%v, %q) = (%t, %v), want %t", name, tc.kind, tc.payload, ok, err, tc.want)
					}
				}
			}
			check("success", step.SuccessMatcher, tt.success, tt.reject)
			check("reject", step.RejectMatcher, tt.reject, tt.success)
		})
	}
}

func TestBuildWebSocketInitializationInvalid(t *testing.T) {
	text := config.MessageConfig{Type: config.MessageText}
	tests := []struct {
		name    string
		step    config.InitializationStepConfig
		wantErr string
	}{
		{"unknown message type", config.InitializationStepConfig{}, "unsupported initial message type"},
		{"invalid text", config.InitializationStepConfig{Message: config.MessageConfig{Type: config.MessageText, Payload: []byte{0xff}}}, "valid UTF-8"},
		{"invalid regex", config.InitializationStepConfig{Message: text, Response: &config.ResponseMatcherConfig{SuccessMatcher: matchconfig.RegexMatcherConfig{Pattern: "("}}}, "invalid regex"},
		{"missing success", config.InitializationStepConfig{Message: text, Response: &config.ResponseMatcherConfig{}}, "success matcher is required"},
		{"invalid reject", config.InitializationStepConfig{Message: text, Response: &config.ResponseMatcherConfig{SuccessMatcher: matchconfig.ExactMatcherConfig{}, RejectMatcher: matchconfig.JSONMatcherConfig{}}}, "reject matcher: JSON matcher requires conditions"},
		{"missing timeout", config.InitializationStepConfig{Message: text, Response: &config.ResponseMatcherConfig{SuccessMatcher: matchconfig.ExactMatcherConfig{Expected: []byte("ok")}}}, "response timeout must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := buildWebSocketInitialization(config.InitializationConfig{
				Steps: []config.InitializationStepConfig{tt.step}, MaxPendingEvents: 1, MaxPendingBytes: 128,
			})
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want %q", err, tt.wantErr)
			}
		})
	}
}
