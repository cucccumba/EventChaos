package websocket

import (
	"net/http"
	"strings"
	"testing"
)

func TestValidateHeaders(t *testing.T) {
	tests := []struct {
		name    string
		headers http.Header
		wantErr bool
	}{
		{
			name: "empty headers",
		},
		{
			name: "authorization",
			headers: http.Header{
				"Authorization": {"Bearer test-token"},
			},
		},
		{
			name: "custom header",
			headers: http.Header{
				"X-API-Key": {"test-key"},
			},
		},
		{
			name: "multiple values",
			headers: http.Header{
				"X-Custom": {"first", "second"},
			},
		},
		{
			name: "reserved connection",
			headers: http.Header{
				"connection": {"upgrade"},
			},
			wantErr: true,
		},
		{
			name: "reserved websocket key",
			headers: http.Header{
				"Sec-WebSocket-Key": {"invalid"},
			},
			wantErr: true,
		},
		{
			name: "reserved subprotocol",
			headers: http.Header{
				"SEC-WEBSOCKET-PROTOCOL": {"custom"},
			},
			wantErr: true,
		},
		{
			name: "invalid name",
			headers: http.Header{
				"Invalid Header": {"value"},
			},
			wantErr: true,
		},
		{
			name: "header injection",
			headers: http.Header{
				"Authorization": {
					"secret\r\nInjected: value",
				},
			},
			wantErr: true,
		},
		{
			name: "duplicate canonical name",
			headers: http.Header{
				"Authorization": {"first"},
				"authorization": {"second"},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateProxyHeaders(tt.headers)

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"unexpected validation result: %v",
					err,
				)
			}
		})
	}
}

func TestHeaderValidationRedactsValues(t *testing.T) {
	const secret = "super-secret-token"

	headers := http.Header{
		"Authorization": {
			secret + "\r\ninvalid",
		},
	}

	err := ValidateProxyHeaders(headers)

	if err == nil {
		t.Fatal("expected validation error")
	}

	if strings.Contains(err.Error(), secret) {
		t.Fatal("header value leaked")
	}
}

func TestValidateForwardHeaders(t *testing.T) {
	tests := []struct {
		name    string
		headers []string
		wantErr bool
	}{
		{
			name: "empty",
		},
		{
			name: "authorization",
			headers: []string{
				"Authorization",
			},
		},
		{
			name: "multiple headers",
			headers: []string{
				"Authorization",
				"X-Request-ID",
				"Cookie",
			},
		},
		{
			name:    "reserved connection",
			headers: []string{"Connection"},
			wantErr: true,
		},
		{
			name:    "reserved websocket key",
			headers: []string{"sec-websocket-key"},
			wantErr: true,
		},
		{
			name:    "invalid header",
			headers: []string{"Invalid Header"},
			wantErr: true,
		},
		{
			name:    "wildcard",
			headers: []string{"*"},
			wantErr: true,
		},
		{
			name: "duplicate canonical name",
			headers: []string{
				"Authorization",
				"authorization",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateForwardHeaders(
				tt.headers,
			)

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"unexpected validation result: %v",
					err,
				)
			}
		})
	}
}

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
