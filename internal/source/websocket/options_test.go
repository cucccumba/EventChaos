package websocket

import (
	"testing"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options Options
		wantErr bool
	}{
		{
			name: "valid ws",
			options: Options{
				SourceOptions: transport.SourceOptions{
					URL:            "ws://localhost:8080/events",
					MaxMessageSize: 1024,
				},
			},
		},
		{
			name: "valid wss",
			options: Options{
				SourceOptions: transport.SourceOptions{
					URL:            "wss://example.com/events",
					MaxMessageSize: 1024,
				},
			},
		},
		{
			name: "empty URL",
			options: Options{
				SourceOptions: transport.SourceOptions{
					MaxMessageSize: 1024,
				},
			},
			wantErr: true,
		},
		{
			name: "invalid URL",
			options: Options{
				SourceOptions: transport.SourceOptions{
					URL:            "://invalid",
					MaxMessageSize: 1024,
				},
			},
			wantErr: true,
		},
		{
			name: "unsupported scheme",
			options: Options{
				SourceOptions: transport.SourceOptions{
					URL:            "ftp://example.com",
					MaxMessageSize: 1024,
				},
			},
			wantErr: true,
		},
		{
			name: "missing host",
			options: Options{
				SourceOptions: transport.SourceOptions{
					URL:            "ws:///events",
					MaxMessageSize: 1024,
				},
			},
			wantErr: true,
		},
		{
			name: "zero limit",
			options: Options{
				SourceOptions: transport.SourceOptions{
					URL: "ws://localhost:8080",
				},
			},
			wantErr: true,
		},
		{
			name: "negative limit",
			options: Options{
				SourceOptions: transport.SourceOptions{
					URL:            "ws://localhost:8080",
					MaxMessageSize: -1,
				},
			},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.options.Validate()

			if (err != nil) != tc.wantErr {
				t.Fatalf(
					"Validate() error = %v, wantErr = %v",
					err,
					tc.wantErr,
				)
			}
		})
	}
}

func TestOptionsValidateDisabledReconnect(t *testing.T) {
	options := Options{SourceOptions: transport.DefaultSourceOptions()}
	options.URL = "ws://localhost/events"
	options.Reconnect.MaxAttempts = -1
	if err := options.Validate(); err == nil {
		t.Fatal("accepted negative max_attempts with reconnect disabled")
	}
}
