package scenario

import (
	"strings"
	"testing"
)

func TestDecodeWebSocketProxy(t *testing.T) {
	const data = `
version: 1
name: websocket-proxy
seed: 42

proxy:
  type: websocket
  drain_timeout: 5s

  upstream:
    url: ws://localhost:9090/events

  downstream:
    listen_address: "127.0.0.1:8080"
    path: /events

  downstream_to_upstream:
    transforms:
      - type: sync_delay
        probability: 0.5

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.2
`

	sc, err := Decode(strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}

	if sc.Proxy == nil {
		t.Fatal("proxy configuration is missing")
	}

	if sc.Proxy.Type != "websocket" {
		t.Fatalf(
			"unexpected proxy type: %q",
			sc.Proxy.Type,
		)
	}

	for _, name := range []string{
		"upstream",
		"downstream",
		"downstream_to_upstream",
		"upstream_to_downstream",
	} {
		if _, exists := sc.Proxy.Params[name]; !exists {
			t.Fatalf(
				"missing proxy parameter: %s",
				name,
			)
		}
	}

	if sc.Source.Type != "" {
		t.Fatal("unexpected source configuration")
	}

	if sc.Sink.Type != "" {
		t.Fatal("unexpected sink configuration")
	}

	if len(sc.Transforms) != 0 {
		t.Fatal("unexpected streaming transforms")
	}
}

func TestDecodeProxyEnvironmentSubstitution(
	t *testing.T,
) {
	const data = `
version: 1
name: websocket-proxy

proxy:
  type: websocket

  upstream:
    url: "${WS_URL}"
    headers:
      Authorization: "Bearer ${ACCESS_TOKEN}"
`

	values := map[string]string{
		"WS_URL":       "wss://localhost/events",
		"ACCESS_TOKEN": "test-token",
	}

	sc, err := DecodeWithEnv(
		strings.NewReader(data),
		func(name string) (string, bool) {
			value, exists := values[name]
			return value, exists
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if sc.Proxy == nil {
		t.Fatal("proxy configuration is missing")
	}

	upstream, ok := sc.Proxy.Params["upstream"].(map[string]any)

	if !ok {
		t.Fatal("invalid upstream configuration")
	}

	if upstream["url"] != "wss://localhost/events" {
		t.Fatal("upstream URL was not expanded")
	}

	headers, ok := upstream["headers"].(map[string]any)

	if !ok {
		t.Fatal("invalid headers configuration")
	}

	if headers["Authorization"] != "Bearer test-token" {
		t.Fatal("authorization header was not expanded")
	}
}

func TestDecodeStreamingScenarioWithoutProxy(
	t *testing.T,
) {
	const data = `
version: 1
name: streaming-scenario

source:
  type: jsonl
  path: events.jsonl

transforms:
  - type: duplicate
    probability: 0.2

sink:
  type: stdout
`

	sc, err := Decode(strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}

	if sc.Proxy != nil {
		t.Fatal("unexpected proxy configuration")
	}

	if sc.Source.Type != "jsonl" {
		t.Fatal("unexpected source type")
	}

	if sc.Sink.Type != "stdout" {
		t.Fatal("unexpected sink type")
	}

	if len(sc.Transforms) != 1 {
		t.Fatal("unexpected transformer count")
	}

	validated, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}

	if validated.Proxy != nil {
		t.Fatal("unexpected validated proxy")
	}
}
