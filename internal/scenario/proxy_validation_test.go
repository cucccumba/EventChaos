package scenario

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/schedule"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestValidateWebSocketProxy(t *testing.T) {
	const data = `
version: 1
name: websocket-proxy
seed: 123

proxy:
  type: websocket

  upstream:
    url: ws://localhost:9090/events
    connect_timeout: 3s

  downstream:
    listen_address: "127.0.0.1:0"

  downstream_to_upstream:
    transforms:
      - type: drop
        probability: 0.1

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.5

      - type: reorder
        window: 4
`

	sc, err := Decode(strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}

	validated, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}

	cfg, ok := validated.Proxy.(WebSocketProxyConfig)
	if !ok {
		t.Fatal("unexpected proxy configuration type")
	}

	if validated.Seed != 123 {
		t.Fatal("unexpected scenario seed")
	}

	if validated.Source != nil ||
		validated.Sink != nil ||
		len(validated.Transforms) != 0 {
		t.Fatal("unexpected streaming configuration")
	}

	if cfg.Upstream.ConnectTimeout != 3*time.Second {
		t.Fatal("unexpected connect timeout")
	}

	if cfg.Downstream.ListenAddress != "127.0.0.1:0" {
		t.Fatal("unexpected listen address")
	}

	requests := cfg.DownstreamToUpstream.Transforms
	responses := cfg.UpstreamToDownstream.Transforms

	if len(requests) != 1 || len(responses) != 2 {
		t.Fatal("unexpected transformer count")
	}

	drop, ok := requests[0].Transformer.(DropConfig)
	if !ok || drop.Probability != 0.1 {
		t.Fatal("invalid drop configuration")
	}

	duplicate, ok := responses[0].Transformer.(DuplicateConfig)
	if !ok || duplicate.Probability != 0.5 {
		t.Fatal("invalid duplicate configuration")
	}

	reorder, ok := responses[1].Transformer.(ReorderConfig)
	if !ok || reorder.Window != 4 {
		t.Fatal("invalid reorder configuration")
	}
}

const scheduledProxyYAML = `
version: 1
name: scheduled-proxy
seed: 42
proxy:
  type: websocket
  upstream:
    url: ws://localhost:9090/events
  downstream:
    listen_address: "127.0.0.1:0"
`

func validateScheduledProxy(t *testing.T, directions string) WebSocketProxyConfig {
	t.Helper()
	sc, err := Decode(strings.NewReader(scheduledProxyYAML + directions))
	if err != nil {
		t.Fatal(err)
	}
	validated, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}
	cfg, ok := validated.Proxy.(WebSocketProxyConfig)
	if !ok {
		t.Fatalf("unexpected proxy configuration type %T", validated.Proxy)
	}
	return cfg
}

func TestValidateWebSocketProxySchedules(t *testing.T) {
	cfg := validateScheduledProxy(t, `
  downstream_to_upstream:
    transforms:
      - type: drop
        probability: 0.1
        schedule:
          start_after: 10s
          duration: 30s

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.5
        schedule:
          start_after_events: 100
          max_events: 50
      - type: reorder
        window: 4
        schedule:
          start_after: 60s
          duration: 15s
`)
	up := cfg.DownstreamToUpstream.Transforms
	down := cfg.UpstreamToDownstream.Transforms
	if len(up) != 1 || len(down) != 2 {
		t.Fatalf("unexpected transform counts: %d/%d", len(up), len(down))
	}
	for _, tt := range []struct {
		name string
		got  *schedule.Config
		want schedule.Config
	}{
		{"drop", up[0].Schedule, schedule.Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second}},
		{"duplicate", down[0].Schedule, schedule.Config{StartAfterEvents: 100, MaxEvents: 50}},
		{"reorder", down[1].Schedule, schedule.Config{StartAfter: time.Minute, Duration: 15 * time.Second}},
	} {
		if tt.got == nil || *tt.got != tt.want {
			t.Errorf("%s schedule = %+v, want %+v", tt.name, tt.got, tt.want)
		}
	}
}

func TestValidateWebSocketProxyInvalidSchedules(t *testing.T) {
	for _, tt := range []struct {
		name      string
		direction string
		raw       string
		wantErr   string
	}{
		{"negative duration", "downstream_to_upstream", "{duration: -1s}", "duration"},
		{"negative event limit", "upstream_to_downstream", "{max_events: -1}", "max_events"},
		{"boolean schedule", "downstream_to_upstream", "true", "must be a mapping"},
		{"conflicting starts", "upstream_to_downstream", "{start_after: 10s, start_after_events: 1}", "mutually exclusive"},
		{"unknown key", "upstream_to_downstream", "{unknown: 10}", "unknown"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := scheduledProxyYAML + fmt.Sprintf(`
  %s:
    transforms:
      - type: drop
        probability: 0.5
        schedule: %s
`, tt.direction, tt.raw)
			sc, err := Decode(strings.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			_, err = sc.Validate()
			if err == nil {
				t.Fatal("expected schedule validation error")
			}
			for _, part := range []string{tt.direction, "transforms", "[0]", "schedule", tt.wantErr} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not contain %q", err, part)
				}
			}
		})
	}
}

func TestValidateWebSocketProxyScheduleWithMatcher(t *testing.T) {
	cfg := validateScheduledProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: drop
        probability: 0.5
        when:
          type: payload
          matcher:
            type: exact
            expected: '{"type":"notification"}'
        schedule:
          start_after: 10s
          duration: 30s
`)
	up := cfg.DownstreamToUpstream.Transforms
	down := cfg.UpstreamToDownstream.Transforms
	if len(up) != 0 || len(down) != 1 {
		t.Fatalf("unexpected transform counts: %d/%d", len(up), len(down))
	}
	if down[0].Matcher == nil {
		t.Fatal("missing payload matcher")
	}
	want := schedule.Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second}
	if got := down[0].Schedule; got == nil || *got != want {
		t.Errorf("schedule = %+v, want %+v", got, want)
	}
}

func TestValidateProxyDefaults(t *testing.T) {
	const data = `
version: 1
name: minimal-proxy

proxy:
  type: websocket
  upstream:
    url: ws://localhost:9090/events
`

	sc, err := Decode(strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}

	validated, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}

	cfg := validated.Proxy.(WebSocketProxyConfig)
	defaults := transport.DefaultProxyOptions()

	if validated.Seed != DefaultSeed {
		t.Fatal("unexpected default seed")
	}

	if cfg.DrainTimeout != defaults.DrainTimeout {
		t.Fatal("unexpected drain timeout")
	}

	if cfg.Downstream.ListenAddress !=
		defaults.Downstream.ListenAddress {
		t.Fatal("unexpected default listener")
	}

	if cfg.Downstream.Path != defaults.Downstream.Path {
		t.Fatal("unexpected default path")
	}

	if cfg.Upstream.ReadBuffer != defaults.Upstream.ReadBuffer {
		t.Fatal("unexpected upstream read buffer")
	}

	if cfg.Downstream.ReadBuffer != defaults.Downstream.ReadBuffer {
		t.Fatal("unexpected downstream read buffer")
	}

	if len(cfg.DownstreamToUpstream.Transforms) != 0 ||
		len(cfg.UpstreamToDownstream.Transforms) != 0 {
		t.Fatal("default pipelines must be empty")
	}
}

func TestRejectInvalidProxyScenarios(t *testing.T) {
	const proxy = "proxy:\n  type: websocket\n  upstream:\n    url: ws://localhost/events\n"

	tests := []struct {
		name   string
		config string
	}{
		{"unknown proxy parameter", proxy + "  unknown: true"},
		{"unknown downstream parameter", proxy + "  downstream: {unknown: true}"},
		{"unknown direction parameter", proxy + "  downstream_to_upstream: {unknown: true}"},
		{"invalid direction type", proxy + "  upstream_to_downstream: false"},
		{"invalid transformer mapping", proxy + "  downstream_to_upstream: {transforms: [drop]}"},
		{"unsupported transformer", proxy + "  upstream_to_downstream: {transforms: [{type: unknown}]}"},
		{"negative drain timeout", proxy + "  drain_timeout: -1s"},
		{"zero connect timeout", proxy + "    connect_timeout: 0s"},
		{"zero read buffer event limit", proxy + "    read_buffer: {max_events: 0}"},
		{"negative read buffer byte limit", proxy + "  downstream: {read_buffer: {max_bytes: -1}}"},
		{"reserved static header", proxy + "    headers: {Connection: upgrade}"},
		{"fragment in URL", "proxy:\n  type: websocket\n  upstream: {url: 'ws://localhost/events#invalid'}"},
		{"duplicate header names", proxy + "    headers: {X-Test: first, x-test: second}"},
		{"duplicate forwarded headers", proxy + "    forward_headers: [X-Test, x-test]"},
		{"wildcard header forwarding", proxy + "    forward_headers: ['*']"},
		{"invalid endpoint path", proxy + "  downstream: {path: relative}"},
		{"invalid listen port", proxy + "  downstream: {listen_address: 'localhost:65536'}"},
		{"mixed proxy and sink", proxy + "sink: {type: stdout}"},
		{"mixed proxy and streaming transforms", proxy + "transforms: [{type: drop, probability: 0.5}]"},
		{
			name: "missing upstream",
			config: `
proxy:
  type: websocket
`,
		},
		{
			name: "unsupported proxy type",
			config: `
proxy:
  type: unknown
`,
		},
		{
			name: "invalid upstream URL",
			config: `
proxy:
  type: websocket
  upstream:
    url: http://localhost/events
`,
		},
		{
			name: "unknown upstream parameter",
			config: `
proxy:
  type: websocket
  upstream:
    url: ws://localhost/events
    unknown: true
`,
		},
		{
			name: "invalid probability",
			config: `
proxy:
  type: websocket
  upstream:
    url: ws://localhost/events
  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 2
`,
		},
		{
			name: "reserved forwarded header",
			config: `
proxy:
  type: websocket
  upstream:
    url: ws://localhost/events
    forward_headers:
      - Connection
`,
		},
		{
			name: "required subprotocol without protocols",
			config: `
proxy:
  type: websocket
  upstream:
    url: ws://localhost/events
  downstream:
    require_subprotocol: true
`,
		},
		{
			name: "mixed execution modes",
			config: `
source:
  type: jsonl
  path: events.jsonl
proxy:
  type: websocket
  upstream:
    url: ws://localhost/events
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := "version: 1\nname: invalid-proxy\n" +
				tt.config

			sc, err := Decode(strings.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}

			if _, err := sc.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
