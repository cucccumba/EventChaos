package websocket

import (
	"bytes"
	"testing"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/event"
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
		{"invalid default", "", nil, 0, 0, true},
		{"invalid UTF-8", "text", []byte{0xff}, ws.MessageBinary, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ev := event.Event{Payload: tc.payload}
			if tc.header != "" {
				ev.Headers = map[string][]byte{MessageTypeHeader: []byte(tc.header)}
			}
			gotType, payload, err := FromEvent(ev, tc.defaultType)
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
		ev, err := ToEvent(typ, want)
		if err != nil {
			t.Fatalf("ToEvent(%v): %v", typ, err)
		}
		gotType, got, err := FromEvent(ev, 0)
		if err != nil || gotType != typ || !bytes.Equal(got, want) {
			t.Errorf("round trip for %v returned (%v, %q, %v)", typ, gotType, got, err)
		}
	}
}
