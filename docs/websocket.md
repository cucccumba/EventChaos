# WebSocket Client Source

EventChaos supports live WebSocket event streams as an input source for declarative chaos scenarios.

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
| `headers` | Empty | Custom HTTP handshake headers. |
| `connect_timeout` | `10s` | Connection establishment timeout. |
| `initialization_timeout` | `30s` | Overall initialization timeout. |
| `reconnect` | Disabled | Automatic reconnection configuration. |
| `tls` | Optional | Custom TLS configuration. |
| `initialization` | Optional | Initial messages and response matching. |

Setting a connection or initialization timeout to `0s` disables that timeout.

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

Matches JSON object fields using dot-separated paths.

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

Array indexing and full JSONPath expressions are not supported.

Numeric equality currently depends on JSON number representation. For example, `1` and `1.0` may not match.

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

## Current Limitations

- Standalone WebSocket Client Source only.
- No transparent session restoration.
- No dynamic credential refresh.
- No extraction of response values into subsequent initialization steps.
- No time-based flushing for reorder buffers.
- No configurable scenario execution limits.
- Standard output writes raw event payloads followed by a newline. Non-JSON or binary messages are not guaranteed to produce valid JSONL.

See [Declarative Scenarios](scenarios.md) for general scenario configuration and [Execution Reports](reports.md) for structured execution results.
