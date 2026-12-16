package websocket

import (
	"net/http"
	"testing"
)

func TestValidateSubprotocols(t *testing.T) {
	tests := []struct {
		name      string
		protocols []string
		wantErr   bool
	}{
		{
			name: "empty",
		},
		{
			name: "valid protocols",
			protocols: []string{
				"graphql-transport-ws",
				"mqtt",
				"v12.stomp",
			},
		},
		{
			name:      "empty protocol",
			protocols: []string{""},
			wantErr:   true,
		},
		{
			name:      "whitespace",
			protocols: []string{"invalid protocol"},
			wantErr:   true,
		},
		{
			name:      "comma",
			protocols: []string{"first,second"},
			wantErr:   true,
		},
		{
			name:      "duplicate",
			protocols: []string{"mqtt", "mqtt"},
			wantErr:   true,
		},
		{
			name:      "case sensitive",
			protocols: []string{"mqtt", "MQTT"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSubprotocols(tt.protocols)

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"unexpected validation result: %v",
					err,
				)
			}
		})
	}
}

func TestSelectSubprotocol(t *testing.T) {
	tests := []struct {
		name      string
		supported []string
		offered   []string
		want      string
	}{
		{
			name:      "matching protocol",
			supported: []string{"mqtt"},
			offered:   []string{"mqtt"},
			want:      "mqtt",
		},
		{
			name:      "server preference",
			supported: []string{"second", "first"},
			offered:   []string{"first", "second"},
			want:      "second",
		},
		{
			name:      "no match",
			supported: []string{"mqtt"},
			offered:   []string{"stomp"},
		},
		{
			name:      "case sensitive",
			supported: []string{"mqtt"},
			offered:   []string{"MQTT"},
		},
		{
			name:    "no configured protocols",
			offered: []string{"mqtt"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := selectSubprotocol(
				tt.supported,
				tt.offered,
			)

			if got != tt.want {
				t.Fatalf(
					"selected %q, want %q",
					got,
					tt.want,
				)
			}
		})
	}
}

func TestOfferedSubprotocols(t *testing.T) {
	headers := http.Header{
		"Sec-Websocket-Protocol": {
			"mqtt, graphql-transport-ws",
			"v12.stomp",
		},
	}

	result := offeredSubprotocols(headers)

	if len(result) != 3 {
		t.Fatalf("unexpected protocol count: %d", len(result))
	}

	if result[0] != "mqtt" ||
		result[1] != "graphql-transport-ws" ||
		result[2] != "v12.stomp" {
		t.Fatal("unexpected offered subprotocols")
	}
}
