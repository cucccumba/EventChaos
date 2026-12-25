# WebSocket Integration

EventChaos supports live WebSocket streams through standalone
WebSocket Client Sources and WebSocket Server Sinks.

Both components can be combined with other event sources,
sinks, and chaos transformers in declarative scenarios.

EventChaos also supports a bidirectional WebSocket chaos proxy
with independent transformation pipelines for client requests
and server responses.

See [WebSocket Chaos Proxy](websocket-proxy.md).

## Quick Start

```yaml
version: 1
name: websocket-chaos
seed: 42

source:
  type: websocket
  url: "${WS_URL}"

transforms:
  - type: duplicate
    probability: 0.2

sink:
  type: stdout
```

Run the scenario:

```bash
export WS_URL=ws://localhost:8080/events

eventchaos run scenario.yaml
```

## Source Configuration

| Parameter | Default | Description |
|---|---|---|
| `url` | Required | WebSocket endpoint using `ws://` or `wss://`. |
| `max_message_size` | `16777216` | Maximum incoming message size in bytes. |
| `read_buffer.max_events` | `16` | Maximum number of queued application messages. |
| `read_buffer.max_bytes` | `16777216` | Maximum total payload bytes in the reader queue. |
| `headers` | Empty | Custom HTTP handshake headers. |
| `connect_timeout` | `10s` | Connection establishment timeout. |
| `initialization_timeout` | `30s` | Overall initialization timeout. |
| `reconnect` | Disabled | Automatic reconnection configuration. |
| `tls` | Optional | Custom TLS configuration. |
| `initialization` | Optional | Initial messages and response matching. |

Setting a connection or initialization timeout to `0s` disables that timeout.

After initialization, a dedicated reader handles upstream Ping/Pong while the
pipeline processes events. If accepting a message would exceed either FIFO limit,
the source closes the connection. It delivers the queued events in order,
then reports a terminal overflow error without reconnecting.

```yaml
source:
  type: websocket
  url: "${WS_URL}"
  read_buffer:
    max_events: 256
    max_bytes: 16777216
```

## Authentication

Custom HTTP headers can be supplied during the WebSocket handshake.

```yaml
headers:
  Authorization: "Bearer ${WS_TOKEN}"
  X-Client: EventChaos
```

Environment variable substitution allows credentials to be supplied externally without storing them in scenario files.

## TLS

Secure WebSocket connections use the system certificate trust store by default.

Custom certificates can be configured through the optional `tls` section.

```yaml
tls:
  ca_file: certificates/ca.pem
  cert_file: certificates/client.pem
  key_file: certificates/client-key.pem
  server_name: discovery.example.com
```

| Parameter | Description |
|---|---|
| `ca_file` | Additional trusted CA certificates in PEM format. |
| `cert_file` | Client certificate for mutual TLS. |
| `key_file` | Client private key. |
| `server_name` | Optional TLS server name override. |
| `insecure_skip_verify` | Disable server certificate verification. Defaults to `false`. |

Client certificate and private key must be specified together.

TLS configuration is only supported for `wss://` endpoints.

Certificate files are loaded during component initialization, not scenario validation.

## Automatic Reconnection

```yaml
reconnect:
  enabled: true
  initial_delay: 1s
  max_delay: 30s
  max_attempts: 10
  jitter: 0.2
```

| Parameter | Default | Description |
|---|---|---|
| `enabled` | `false` | Enable automatic reconnection. |
| `initial_delay` | `1s` | Initial reconnect delay. |
| `max_delay` | `30s` | Maximum backoff delay. |
| `max_attempts` | `0` | Maximum attempts. Zero means unlimited. |
| `jitter` | `0.0` | Random backoff variation between zero and one. |

Reconnection is attempted after retryable connection failures.

Initial connection failures are not retried.

Normal WebSocket closure completes the source without reconnecting.

Initialization steps are executed again after each successful reconnection.

## Connection Initialization

Initialization steps allow EventChaos to send authentication, subscription, or other application-level messages before processing the event stream.

```yaml
initialization:
  max_pending_events: 1000
  max_pending_bytes: 16777216

  steps:
    - message:
        type: text
        payload: '{"action":"subscribe"}'

      response:
        type: exact
        expected: "subscribed"

      response_timeout: 5s
```

Steps are executed sequentially.

If a response matcher is omitted, initialization proceeds immediately after sending the message.

When a response matcher is configured, EventChaos waits until a matching response is received or the response timeout expires.

The default response timeout is `5s`.

### Message Types

| Type | Payload format |
|---|---|
| `text` | UTF-8 string. Default message type. |
| `binary` | Base64-encoded bytes. |

Example binary message:

```yaml
message:
  type: binary
  payload: "AQIDBA=="
```

## Response Matchers

### Exact

Matches the entire response payload.

```yaml
response:
  type: exact
  expected: "OK"
```

### Contains

Matches a non-empty byte sequence within the response payload.

```yaml
response:
  type: contains
  expected: "subscribed"
```

### Regex

Matches text messages using Go regular expressions.

```yaml
response:
  type: regex
  pattern: '^subscription-[0-9]+-ok$'
```

### JSON

Use a dotted field path or a [JSONPath expression](https://www.rfc-editor.org/rfc/rfc9535.html) in both `match` and `reject`.

```yaml
response:
  type: json
  match:
    - path: result.status
      expected: "success"

    - path: result.code
      expected: 200

  reject:
    - path: result.status
      expected: "error"
```

All match conditions must be satisfied.

If all configured reject conditions are satisfied, initialization fails. Reject conditions are evaluated before match conditions.

Expected values preserve JSON-compatible types, including strings, numbers, booleans, and null.

| Path | Selected values |
|---|---|
| `status` | Top-level status |
| `response.status` or `$.response.status` | Nested status |
| `events[0].type` or `$.events[0].type` | Type of the first event |
| `$.events[*].type` | Types of all events that have a type |
| `$.events[?(@.active)]` | Whole event objects with an `active` field, including `false` and `null` |
| `$.events[?(@.active == true)].type` | Types of events whose `active` field is `true` |

A condition passes when at least one selected value equals `expected`. An empty selection never matches, even if `expected` is `null`. Each condition is evaluated independently, so different events can satisfy different conditions. To check two fields on the same event, use a filter.

```yaml
response:
  type: json
  match:
    - path: '$.events[?(@.active == true)].type'
      expected: subscribed
```

Use bracket notation for literal keys containing JSONPath syntax, for example `$['event.type']`.

Both `match` and `reject` use the [JSON value comparison rules](matching.md#expected-value-types).
For example, `1`, `1.0`, and `1e0` match the same numeric condition.

## Pending Events

Messages that do not match the expected initialization response are buffered.

After successful initialization, buffered events are delivered to the transformation pipeline in their original arrival order.

Matching acknowledgement messages are consumed by the initialization process and are not passed to the pipeline.

Buffer limits:

| Parameter | Default |
|---|---|
| `max_pending_events` | `1000` |
| `max_pending_bytes` | `16777216` |

Initialization fails if either limit is exceeded.

## Execution Behavior

WebSocket messages are converted to transport-independent events.

The original message type is preserved in internal event metadata.

A normal server closure completes scenario execution. Retryable connection failures may trigger reconnection when enabled.

Canceling the execution context terminates the scenario.

## WebSocket Server Sink

The WebSocket Server Sink exposes an endpoint that downstream applications can connect to in order to receive transformed events.

EventChaos acts as a WebSocket server, while the application under test acts as a WebSocket client.

### Quick Start

```yaml
version: 1
name: websocket-output
seed: 42

source:
  type: jsonl
  path: examples/events.jsonl

transforms:
  - type: duplicate
    probability: 1.0

sink:
  type: websocket
  listen_address: "127.0.0.1:8080"
  path: /events
```

Run the scenario:

```bash
eventchaos run examples/scenarios/websocket/server-sink.yaml
```

Connect a WebSocket client to `ws://127.0.0.1:8080/events`.

EventChaos waits for the downstream client before initializing the source and processing events.

### Sink Configuration

| Parameter | Default | Description |
|---|---|---|
| `listen_address` | `127.0.0.1:8080` | TCP listener address. |
| `path` | `/events` | WebSocket endpoint path. |
| `accept_timeout` | `30s` | Maximum time to wait for the downstream client. |
| `write_timeout` | `10s` | Maximum duration of a message write. |
| `read_header_timeout` | `5s` | HTTP header and TLS handshake timeout. |
| `max_incoming_message_size` | `16384` | Maximum incoming application message size in bytes. |
| `default_message_type` | `text` | Message type used when WebSocket metadata is absent. |
| `origin_patterns` | Empty | Additional allowed WebSocket origins. |
| `tls` | Optional | Server TLS configuration. |

Setting `accept_timeout` or `write_timeout` to `0s` disables the corresponding timeout.

### Message Types

WebSocket messages retain their original text or binary type when forwarded from a WebSocket Source.

Events without WebSocket message type metadata use `default_message_type`.

Supported message types are `text` and `binary`.

Text messages must contain valid UTF-8. Binary messages preserve their raw payload without additional encoding.

### Connection Lifecycle

The WebSocket Server Sink accepts one downstream client during its lifetime.

Additional connection attempts are rejected with HTTP 409 Conflict.

Publishing is synchronous. When network buffers become saturated, backpressure propagates through the transformation pipeline.

Incoming application messages are read and discarded. WebSocket control frames are handled by the connection.

If the downstream client disconnects, the runner cancels the scenario and reports the disconnect, even while the WebSocket source is waiting for an event or retrying its connection.

Automatic downstream reconnection, broadcasting, message replay, and application-level delivery acknowledgements are not supported.

Normal scenario completion attempts a graceful WebSocket close handshake.

### Server TLS

Providing the `tls` section enables secure WebSocket connections using `wss://`.

```yaml
sink:
  type: websocket
  listen_address: "127.0.0.1:8443"
  path: /events

  tls:
    cert_file: certificates/server.pem
    key_file: certificates/server-key.pem
```

### Mutual TLS

Mutual TLS requires downstream clients to present a certificate trusted by the configured client CA pool.

```yaml
tls:
  cert_file: certificates/server.pem
  key_file: certificates/server-key.pem
  require_client_cert: true
  client_ca_file: certificates/client-ca.pem
```

| Parameter | Description |
|---|---|
| `cert_file` | Server certificate in PEM format. Required when TLS is enabled. |
| `key_file` | Server private key. Required when TLS is enabled. |
| `require_client_cert` | Require and verify client certificates. Defaults to `false`. |
| `client_ca_file` | Explicitly trusted client certificates or CA certificates. Required for mutual TLS. |

Certificate files are loaded during component initialization, not scenario validation.

### Origin Validation

Additional WebSocket origins may be permitted using origin patterns:

```yaml
origin_patterns:
  - "app.example.com"
  - "*.internal.example.com"
```

By default, the standard WebSocket origin validation policy applies.

Origin validation is not a substitute for client authentication. Use mutual TLS when downstream client authentication is required.

The default listener is restricted to loopback access. Binding to external interfaces should be done only when remote access is required.

## WebSocket Relay

Combining a WebSocket Client Source with a WebSocket Server Sink allows EventChaos to apply chaos transformations to live event streams.

```yaml
version: 1
name: websocket-relay
seed: 42

source:
  type: websocket
  url: "${WS_URL}"

transforms:
  - type: duplicate
    probability: 0.2

  - type: reorder
    window: 5

sink:
  type: websocket
  listen_address: "127.0.0.1:8080"
  path: /events
```

The downstream client must connect before EventChaos establishes the upstream connection.

This configuration implements a unidirectional event relay, not a transparent bidirectional proxy. Downstream application messages are not forwarded to the upstream server. Upstream authentication and subscription messages must be configured through the WebSocket Source.

For applications that need to send subscriptions, requests,
or other application messages through EventChaos to an upstream
server, use [Bidirectional WebSocket Chaos Proxy](websocket-proxy.md)
instead of a unidirectional relay.

## Current Limitations

- No transparent session restoration.
- No dynamic credential refresh.
- No extraction of response values into subsequent initialization steps.
- Standard output writes raw event payloads followed by a newline. Non-JSON or binary messages are not guaranteed to produce valid JSONL.
- One downstream WebSocket client per sink lifetime.
- No downstream reconnection or message replay.
- No application-level delivery acknowledgements.

See [Declarative Scenarios](scenarios.md) for general scenario configuration and [Execution Reports](reports.md) for structured execution results.
