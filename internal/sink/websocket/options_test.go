package websocket

import (
	"bytes"
	"testing"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestFromEvent(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		header                string
		payload               []byte
		defaultType, wantType ws.MessageType
		wantErr               bool
	}{
		{"text metadata", "text", []byte("héllo"), ws.MessageBinary, ws.MessageText, false},
		{"binary metadata", "binary", []byte{0xff}, ws.MessageText, ws.MessageBinary, false},
		{"default type", "", []byte{0xff}, ws.MessageBinary, ws.MessageBinary, false},
		{"invalid metadata", "unknown", nil, ws.MessageText, 0, true},
		{"invalid UTF-8", "text", []byte{0xff}, ws.MessageBinary, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ev := event.Event{Payload: tc.payload}
			if tc.header != "" {
				ev.Headers = map[string][]byte{transport.MessageTypeHeader: []byte(tc.header)}
			}
			gotType, payload, err := transport.FromEvent(ev, tc.defaultType)
			if (err != nil) != tc.wantErr {
				t.Fatalf("FromEvent() error = %v, want error %t", err, tc.wantErr)
			}
			if !tc.wantErr && (gotType != tc.wantType || !bytes.Equal(payload, tc.payload)) {
				t.Errorf("FromEvent() = (%v, %x), want (%v, %x)", gotType, payload, tc.wantType, tc.payload)
			}
		})
	}
}

func TestMessageRoundTrip(t *testing.T) {
	for _, typ := range []ws.MessageType{ws.MessageText, ws.MessageBinary} {
		want := []byte("message")
		ev, err := transport.ToEvent(typ, want)
		if err != nil {
			t.Fatalf("ToEvent(%v): %v", typ, err)
		}
		gotType, got, err := transport.FromEvent(ev, 0)
		if err != nil || gotType != typ || !bytes.Equal(got, want) {
			t.Errorf("round trip for %v returned (%v, %q, %v)", typ, gotType, got, err)
		}
	}
}

func TestDefaultOptions(t *testing.T) {
	if err := DefaultOptions().Validate(); err != nil {
		t.Fatalf("invalid default options: %v", err)
	}
}

func TestOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*Options)
		wantErr bool
	}{
		{"missing port", func(o *Options) { o.ListenAddress = "localhost" }, true},
		{"nonnumeric port", func(o *Options) { o.ListenAddress = ":http" }, true},
		{"negative port", func(o *Options) { o.ListenAddress = ":-1" }, true},
		{"port too large", func(o *Options) { o.ListenAddress = ":65536" }, true},
		{"relative path", func(o *Options) { o.Path = "events" }, true},
		{"query in path", func(o *Options) { o.Path = "/events?q" }, true},
		{"negative accept timeout", func(o *Options) { o.AcceptTimeout = -1 }, true},
		{"negative write timeout", func(o *Options) { o.WriteTimeout = -1 }, true},
		{"zero header timeout", func(o *Options) { o.ReadHeaderTimeout = 0 }, true},
		{"zero message limit", func(o *Options) { o.MaxIncomingMessageSize = 0 }, true},
		{"unsupported message type", func(o *Options) { o.DefaultMessageType = 0 }, true},
		{"ephemeral port", func(o *Options) { o.ListenAddress = ":0" }, false},
		{"maximum port", func(o *Options) { o.ListenAddress = "[::1]:65535" }, false},
		{"zero accept and write timeouts", func(o *Options) { o.AcceptTimeout, o.WriteTimeout = 0, 0 }, false},
		{"binary messages", func(o *Options) { o.DefaultMessageType = ws.MessageBinary }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := DefaultOptions()
			tc.change(&o)
			if err := o.Validate(); (err != nil) != tc.wantErr {
				t.Errorf("Validate() error = %v, want error %t", err, tc.wantErr)
			}
		})
	}
}
