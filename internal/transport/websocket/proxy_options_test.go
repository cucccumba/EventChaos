package websocket

import "testing"

func TestProxyOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ProxyOptions)
		want   string
	}{
		{"defaults", func(*ProxyOptions) {}, ""},
		{"zero drain", func(o *ProxyOptions) { o.DrainTimeout = 0 }, ""},
		{"negative drain", func(o *ProxyOptions) { o.DrainTimeout = -1 }, "drain timeout"},
		{"invalid URL", func(o *ProxyOptions) { o.Upstream.URL = "http://host" }, "upstream: websocket URL"},
		{"fragment", func(o *ProxyOptions) { o.Upstream.URL += "#fragment" }, "upstream: websocket URL must not contain a fragment"},
		{"connect", func(o *ProxyOptions) { o.Upstream.ConnectTimeout = 0 }, "upstream: connect timeout"},
		{"upstream write", func(o *ProxyOptions) { o.Upstream.WriteTimeout = 0 }, "upstream: write timeout"},
		{"upstream size", func(o *ProxyOptions) { o.Upstream.MaxMessageSize = 0 }, "upstream: maximum message size"},
		{"upstream buffer", func(o *ProxyOptions) { o.Upstream.ReadBuffer.MaxBytes = 0 }, "upstream: read buffer: max_bytes"},
		{"forward headers", func(o *ProxyOptions) { o.Upstream.ForwardHeaders = []string{"*"} }, "upstream: forward headers:"},
		{"server", func(o *ProxyOptions) { o.Downstream.Path = "" }, "downstream: invalid websocket path"},
		{"accept", func(o *ProxyOptions) { o.Downstream.AcceptTimeout = 0 }, "downstream: accept timeout"},
		{"downstream write", func(o *ProxyOptions) { o.Downstream.WriteTimeout = 0 }, "downstream: write timeout"},
		{"downstream size", func(o *ProxyOptions) { o.Downstream.MaxMessageSize = 0 }, "downstream: maximum message size"},
		{"downstream buffer", func(o *ProxyOptions) { o.Downstream.ReadBuffer.MaxEvents = 0 }, "downstream: read buffer: max_events"},
		{"duplicate protocol", func(o *ProxyOptions) { o.Downstream.Subprotocols = []string{"mqtt", "mqtt"} }, "downstream: subprotocols:"},
		{"required protocol", func(o *ProxyOptions) { o.Downstream.RequireSubprotocol = true }, "downstream: required subprotocol"},
		{"supported protocol", func(o *ProxyOptions) {
			o.Downstream.RequireSubprotocol = true
			o.Downstream.Subprotocols = []string{"mqtt"}
		}, ""},
		{"header bytes", func(o *ProxyOptions) { o.Downstream.MaxHeaderBytes = -1 }, "downstream: maximum header bytes"},
		{"handshake", func(o *ProxyOptions) { o.Downstream.HandshakeWriteTimeout = -1 }, "downstream: handshake write timeout"},
		{"zero header limits", func(o *ProxyOptions) { o.Downstream.HandshakeWriteTimeout = 0; o.Downstream.MaxHeaderBytes = 0 }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := DefaultProxyOptions()
			o.Upstream.URL = "ws://localhost/events"
			tc.change(&o)
			checkErrorContains(t, o.Validate(false), tc.want)
		})
	}
}

func TestValidateProxyStaticHeaders(t *testing.T) {
	for _, tc := range []struct {
		headers map[string]string
		wantErr bool
	}{
		{nil, false},
		{map[string]string{"X-Test": "a\tb"}, false},
		{map[string]string{"Connection": "upgrade"}, true},
		{map[string]string{"X-Test": "\x00"}, true},
		{map[string]string{"X-Test": "\x7f"}, true},
		{map[string]string{"X-Test": "a", "x-test": "b"}, true},
	} {
		if err := ValidateProxyStaticHeaders(tc.headers); (err != nil) != tc.wantErr {
			t.Errorf("headers %q: %v, want error %t", tc.headers, err, tc.wantErr)
		}
	}
}
