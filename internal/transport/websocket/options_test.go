package websocket

import (
	"math"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func checkErrorContains(t *testing.T, err error, want string) {
	t.Helper()
	if want == "" {
		if err != nil {
			t.Fatal(err)
		}
	} else if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %v, want error containing %q", err, want)
	}
}

func TestOptionDefaults(t *testing.T) {
	buffer := ReadBufferLimits{MaxEvents: 16, MaxBytes: 16 << 20}
	source := DefaultSourceOptions()
	if source.ReadBuffer != buffer || source.MaxMessageSize != 16<<20 ||
		source.ConnectTimeout != 10*time.Second || source.InitializationTimeout != 30*time.Second ||
		source.Reconnect != (ReconnectOptions{InitialDelay: time.Second, MaxDelay: 30 * time.Second}) {
		t.Errorf("source defaults: %+v", source)
	}
	sink := DefaultSinkOptions()
	if sink.ListenAddress != "127.0.0.1:8080" || sink.Path != "/events" ||
		sink.AcceptTimeout != 30*time.Second || sink.WriteTimeout != 10*time.Second ||
		sink.ReadHeaderTimeout != 5*time.Second || sink.DefaultMessageType != ws.MessageText ||
		sink.MaxIncomingMessageSize != 16<<10 {
		t.Errorf("sink defaults: %+v", sink)
	}
	proxy := DefaultProxyOptions()
	up, down := proxy.Upstream, proxy.Downstream
	if proxy.DrainTimeout != 5*time.Second || up.ReadBuffer != buffer || down.ReadBuffer != buffer ||
		up.ConnectTimeout != 10*time.Second || up.WriteTimeout != 10*time.Second ||
		up.MaxMessageSize != 16<<10 || down.MaxMessageSize != 16<<10 ||
		down.AcceptTimeout != time.Minute || down.MaxHeaderBytes != 64<<10 ||
		down.HandshakeWriteTimeout != 5*time.Second {
		t.Errorf("proxy defaults: %+v", proxy)
	}
}

func TestValidateURL(t *testing.T) {
	for _, tc := range []struct {
		url  string
		tls  bool
		want string
	}{
		{"ws://localhost:8080", false, ""},
		{"wss://example.com/events", true, ""},
		{"wss://example.com/events?token=test", false, ""},
		{"ws://[::1]:8080", false, ""},
		{"", false, "required"},
		{"  ", false, "required"},
		{"ws://host/%zz", false, "invalid websocket URL"},
		{"http://host", false, "scheme"},
		{"https://host", false, "scheme"},
		{"ws:///path", false, "host"},
		{"ws://host", true, "requires wss"},
	} {
		t.Run(tc.url, func(t *testing.T) { checkErrorContains(t, ValidateURL(tc.url, tc.tls), tc.want) })
	}
}

func TestReadBufferLimitsValidate(t *testing.T) {
	for _, tc := range []struct {
		limits ReadBufferLimits
		want   string
	}{
		{ReadBufferLimits{1, 1}, ""},
		{ReadBufferLimits{0, 1}, "max_events"},
		{ReadBufferLimits{-1, 1}, "max_events"},
		{ReadBufferLimits{1, 0}, "max_bytes"},
		{ReadBufferLimits{1, -1}, "max_bytes"},
	} {
		checkErrorContains(t, tc.limits.Validate(), tc.want)
	}
}

func TestReconnectOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		name         string
		initial, max time.Duration
		attempts     int
		jitter       float64
		want         string
	}{
		{"minimum", 1, 1, 0, 0, ""},
		{"maximum jitter", 1, 2, 1, 1, ""},
		{"zero initial", 0, 1, 0, 0, "initial_delay"},
		{"negative initial", -1, 1, 0, 0, "initial_delay"},
		{"short maximum", 2, 1, 0, 0, "max_delay"},
		{"negative attempts", 1, 1, -1, 0, "max_attempts"},
		{"negative jitter", 1, 1, 0, -0.01, "jitter"},
		{"large jitter", 1, 1, 0, 1.01, "jitter"},
		{"NaN", 1, 1, 0, math.NaN(), "jitter"},
		{"positive infinity", 1, 1, 0, math.Inf(1), "jitter"},
		{"negative infinity", 1, 1, 0, math.Inf(-1), "jitter"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := ReconnectOptions{Enabled: true, InitialDelay: tc.initial, MaxDelay: tc.max, MaxAttempts: tc.attempts, Jitter: tc.jitter}
			checkErrorContains(t, o.Validate(), tc.want)
		})
	}
}

func TestSourceOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*SourceOptions)
		want   string
	}{
		{"defaults", func(*SourceOptions) {}, ""},
		{"url", func(o *SourceOptions) { o.URL = "" }, "required"},
		{"size", func(o *SourceOptions) { o.MaxMessageSize = 0 }, "max_message_size"},
		{"buffer", func(o *SourceOptions) { o.ReadBuffer.MaxEvents = -1 }, "read_buffer: max_events"},
		{"connect", func(o *SourceOptions) { o.ConnectTimeout = -1 }, "connect_timeout"},
		{"initialize", func(o *SourceOptions) { o.InitializationTimeout = -1 }, "initialization_timeout"},
		{"disabled timeouts", func(o *SourceOptions) { o.ConnectTimeout = 0; o.InitializationTimeout = 0 }, ""},
		{"reconnect", func(o *SourceOptions) { o.Reconnect.Jitter = 2 }, "reconnect: jitter"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := DefaultSourceOptions()
			o.URL = "ws://localhost"
			tc.change(&o)
			checkErrorContains(t, o.Validate(false), tc.want)
		})
	}
}

func TestValidateOriginPatterns(t *testing.T) {
	for _, tc := range []struct {
		patterns []string
		want     string
	}{
		{nil, ""},
		{[]string{"*.example.org", "localhost:8080"}, ""},
		{[]string{"ok", ""}, "pattern 1 must not be empty"},
		{[]string{"a b"}, "whitespace"},
		{[]string{"a\tb"}, "whitespace"},
		{[]string{"a\r\n"}, "whitespace"},
		{[]string{"ok", "["}, "invalid origin pattern 1"},
	} {
		checkErrorContains(t, ValidateOriginPatterns(tc.patterns), tc.want)
	}
}

func TestServerOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ServerOptions)
		want   string
	}{
		{"defaults", func(*ServerOptions) {}, ""},
		{"ephemeral", func(o *ServerOptions) { o.ListenAddress = "127.0.0.1:0" }, ""},
		{"IPv6", func(o *ServerOptions) { o.ListenAddress = "[::1]:65535" }, ""},
		{"missing port", func(o *ServerOptions) { o.ListenAddress = "localhost" }, "host:port"},
		{"negative port", func(o *ServerOptions) { o.ListenAddress = "localhost:-1" }, "invalid listen port"},
		{"port overflow", func(o *ServerOptions) { o.ListenAddress = ":65536" }, "invalid listen port"},
		{"named port", func(o *ServerOptions) { o.ListenAddress = ":http" }, "invalid listen port"},
		{"accept", func(o *ServerOptions) { o.AcceptTimeout = -1 }, "accept_timeout"},
		{"write", func(o *ServerOptions) { o.WriteTimeout = -1 }, "write_timeout"},
		{"headers", func(o *ServerOptions) { o.ReadHeaderTimeout = 0 }, "read_header_timeout"},
		{"origin", func(o *ServerOptions) { o.OriginPatterns = []string{"["} }, "origin_patterns:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := DefaultServerOptions()
			tc.change(&o)
			checkErrorContains(t, o.Validate(), tc.want)
		})
	}
	for _, path := range []string{"", "relative", "/?q", "/#", "/a b", "/\t", "/\r", "/\n", "/{", "/}", "/%"} {
		o := DefaultServerOptions()
		o.Path = path
		if err := o.Validate(); err == nil {
			t.Errorf("accepted path %q", path)
		}
	}
}

func TestSinkOptionsValidate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*SinkOptions)
		want   string
	}{
		{"defaults", func(*SinkOptions) {}, ""},
		{"binary", func(o *SinkOptions) { o.DefaultMessageType = ws.MessageBinary }, ""},
		{"unknown", func(o *SinkOptions) { o.DefaultMessageType = 0 }, "default_message_type"},
		{"size", func(o *SinkOptions) { o.MaxIncomingMessageSize = 0 }, "max_incoming_message_size"},
		{"server", func(o *SinkOptions) { o.Path = "" }, "path"},
		{"disabled timeouts", func(o *SinkOptions) { o.AcceptTimeout = 0; o.WriteTimeout = 0 }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := DefaultSinkOptions()
			tc.change(&o)
			checkErrorContains(t, o.Validate(), tc.want)
		})
	}
}
