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
			err := validateHeaders(tt.headers)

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

	err := validateHeaders(headers)

	if err == nil {
		t.Fatal("expected validation error")
	}

	if strings.Contains(err.Error(), secret) {
		t.Fatal("header value leaked")
	}
}

func TestCloneHeaders(t *testing.T) {
	original := http.Header{
		"authorization": {"Bearer original"},
		"x-custom":      {"first", "second"},
	}

	cloned := cloneHeaders(original)

	if cloned.Get("Authorization") !=
		"Bearer original" {
		t.Fatal("header was not canonicalized")
	}

	original["authorization"][0] =
		"Bearer modified"

	original["x-custom"][0] = "modified"

	if cloned.Get("Authorization") !=
		"Bearer original" {
		t.Fatal("authorization values are shared")
	}

	if cloned.Get("X-Custom") != "first" {
		t.Fatal("custom header values are shared")
	}
}
