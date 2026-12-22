package factory

import (
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/matcher"
	config "github.com/cucccumba/eventchaos/internal/scenario/websocket"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestBuildWebSocketInitialization(t *testing.T) {
	exact, contains := []byte("ready"), []byte("ack")
	jsonMatcher := func(expected string) transport.ResponseMatcher {
		m, err := matcher.NewJSONMatcher([]matcher.JSONCondition{{Path: "ok", Expected: []byte(expected)}})
		if err != nil {
			t.Fatal(err)
		}
		return transport.PayloadMatcherAdapter{Matcher: m, TextOnly: true}
	}
	tests := []struct {
		name        string
		messageType config.MessageType
		wantType    ws.MessageType
		payload     string
		response    config.MatcherConfig
		wantSuccess transport.ResponseMatcher
		wantReject  transport.ResponseMatcher
	}{
		{"send only", config.MessageText, ws.MessageText, "hello", nil, nil, nil},
		{"exact", config.MessageText, ws.MessageText, "hello",
			config.ExactMatcherConfig{Expected: exact}, transport.PayloadMatcherAdapter{Matcher: matcher.ExactMatcher{Expected: []byte("ready")}}, nil},
		{"contains", config.MessageBinary, ws.MessageBinary, "\x00\xff",
			config.ContainsMatcherConfig{Expected: contains}, transport.PayloadMatcherAdapter{Matcher: matcher.ContainsMatcher{Expected: []byte("ack")}}, nil},
		{"regex", config.MessageText, ws.MessageText, "start",
			config.RegexMatcherConfig{Pattern: "^ok$"}, transport.PayloadMatcherAdapter{Matcher: matcher.RegexMatcher{Pattern: regexp.MustCompile("^ok$")}, TextOnly: true}, nil},
		{"json", config.MessageText, ws.MessageText, "subscribe",
			config.JSONMatcherConfig{
				MatchConditions: []config.JSONConditionConfig{{Path: "ok", Expected: []byte("true")}},
			}, jsonMatcher("true"), nil},
		{"json with rejection", config.MessageText, ws.MessageText, "subscribe",
			config.JSONMatcherConfig{
				MatchConditions:  []config.JSONConditionConfig{{Path: "ok", Expected: []byte("true")}},
				RejectConditions: []config.JSONConditionConfig{{Path: "ok", Expected: []byte("false")}},
			}, jsonMatcher("true"), jsonMatcher("false")},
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
			switch response := tt.response.(type) {
			case config.ExactMatcherConfig:
				response.Expected[0]++
			case config.ContainsMatcherConfig:
				response.Expected[0]++
			case config.JSONMatcherConfig:
				response.MatchConditions[0].Expected[0]++
				if len(response.RejectConditions) > 0 {
					response.RejectConditions[0].Expected[0]++
				}
			}
			want := transport.InitializationOptions{
				MaxPendingEvents: 2, MaxPendingBytes: 128,
				Steps: []transport.InitializationStep{{
					Message:         transport.InitialMessage{Type: tt.wantType, Payload: []byte(tt.payload)},
					SuccessMatcher:  tt.wantSuccess,
					RejectMatcher:   tt.wantReject,
					ResponseTimeout: time.Second,
				}},
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("initialization options = %+v, want %+v", got, want)
			}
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
		{"invalid regex", config.InitializationStepConfig{Message: text, Response: config.RegexMatcherConfig{Pattern: "("}}, "invalid regex"},
		{"missing timeout", config.InitializationStepConfig{Message: text, Response: config.ExactMatcherConfig{Expected: []byte("ok")}}, "response timeout must be positive"},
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
