package websocket

import (
	"testing"

	ws "github.com/coder/websocket"
)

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
