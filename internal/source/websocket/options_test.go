package websocket

import "testing"

func TestOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options Options
		wantErr bool
	}{
		{
			name: "valid ws",
			options: Options{
				URL:            "ws://localhost:8080/events",
				MaxMessageSize: 1024,
			},
		},
		{
			name: "valid wss",
			options: Options{
				URL:            "wss://example.com/events",
				MaxMessageSize: 1024,
			},
		},
		{
			name: "empty URL",
			options: Options{
				MaxMessageSize: 1024,
			},
			wantErr: true,
		},
		{
			name: "invalid URL",
			options: Options{
				URL:            "://invalid",
				MaxMessageSize: 1024,
			},
			wantErr: true,
		},
		{
			name: "unsupported scheme",
			options: Options{
				URL:            "ftp://example.com",
				MaxMessageSize: 1024,
			},
			wantErr: true,
		},
		{
			name: "missing host",
			options: Options{
				URL:            "ws:///events",
				MaxMessageSize: 1024,
			},
			wantErr: true,
		},
		{
			name: "zero limit",
			options: Options{
				URL: "ws://localhost:8080",
			},
			wantErr: true,
		},
		{
			name: "negative limit",
			options: Options{
				URL:            "ws://localhost:8080",
				MaxMessageSize: -1,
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
