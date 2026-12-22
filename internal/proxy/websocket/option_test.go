package websocket

import "testing"

func validOptions() Options {
	options := DefaultOptions()
	options.Upstream.URL = "ws://localhost:9090/events"

	return options
}

func TestOptionsValidate(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*Options)
	}{
		{
			name: "negative drain timeout",
			modify: func(o *Options) {
				o.DrainTimeout = -1
			},
		},
		{
			name: "invalid upstream URL",
			modify: func(o *Options) {
				o.Upstream.URL = "invalid"
			},
		},
		{
			name: "invalid scheme",
			modify: func(o *Options) {
				o.Upstream.URL = "http://localhost"
			},
		},
		{
			name: "missing host",
			modify: func(o *Options) {
				o.Upstream.URL = "ws:///events"
			},
		},
		{
			name: "invalid connect timeout",
			modify: func(o *Options) {
				o.Upstream.ConnectTimeout = 0
			},
		},
		{
			name: "invalid listen address",
			modify: func(o *Options) {
				o.Downstream.ListenAddress = "localhost"
			},
		},
		{
			name: "invalid port",
			modify: func(o *Options) {
				o.Downstream.ListenAddress = "localhost:99999"
			},
		},
		{
			name: "invalid path",
			modify: func(o *Options) {
				o.Downstream.Path = "events"
			},
		},
		{
			name:   "zero downstream accept timeout",
			modify: func(o *Options) { o.Downstream.AcceptTimeout = 0 },
		},
		{
			name:   "zero downstream write timeout",
			modify: func(o *Options) { o.Downstream.WriteTimeout = 0 },
		},
		{
			name:   "invalid downstream origin",
			modify: func(o *Options) { o.Downstream.OriginPatterns = []string{"["} },
		},
		{
			name: "invalid message size",
			modify: func(o *Options) {
				o.Downstream.MaxMessageSize = 0
			},
		},
		{
			name: "invalid read buffer",
			modify: func(o *Options) {
				o.Upstream.ReadBuffer.MaxEvents = 0
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := validOptions()
			tt.modify(&options)

			if err := options.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestValidOptions(t *testing.T) {
	options := validOptions()

	if err := options.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestDynamicListenPort(t *testing.T) {
	options := validOptions()
	options.Downstream.ListenAddress = "127.0.0.1:0"

	if err := options.Validate(); err != nil {
		t.Fatal(err)
	}
}
