# Bidirectional WebSocket Chaos Proxy

EventChaos provides an application-message-level WebSocket proxy for testing the resilience of applications communicating with live WebSocket servers.

Unlike a unidirectional WebSocket relay, the proxy forwards application messages in both directions and applies independent chaos transformations to each direction.

## Quick Start

Create a scenario:

```yaml
version: 1
name: websocket-proxy
seed: 42

proxy:
  type: websocket

  upstream:
    url: "${UPSTREAM_WS_URL}"

  downstream:
    listen_address: "127.0.0.1:8080"
    path: /events

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.2

      - type: drop
        probability: 0.05
```

Run the scenario:

```bash
export UPSTREAM_WS_URL=ws://localhost:9090/events

eventchaos run scenario.yaml --report report.json
```

Configure your application to connect to `ws://127.0.0.1:8080/events` instead of the original upstream endpoint.

EventChaos prints its listening endpoint to standard error and waits for a downstream client.

## Execution Model

```text
Client ──> Downstream-to-Upstream Pipeline ──> Server
Client <── Upstream-to-Downstream Pipeline <── Server
```

The proxy establishes two independent WebSocket connections.

Each direction has its own transformation pipeline, random seeds, transformer state, bounded read queue, and execution metrics.

Transformers are executed in declaration order within each direction.

An omitted or empty directional transformer list forwards application messages without modifications.

Proxy scenarios cannot be combined with streaming source, transforms, or sink configurations.

## Directional Transformations

Configure different transformations for client requests and server responses:

```yaml
downstream_to_upstream:
  transforms:
    - type: sync_delay
      probability: 0.2
      min_delay: 100ms
      max_delay: 500ms

upstream_to_downstream:
  transforms:
    - type: duplicate
      probability: 0.2

    - type: drop
      probability: 0.05

    - type: reorder
      window: 3
```

All supported transformers may be used in either direction.

Synchronous delays block processing within the affected direction, without directly blocking the opposite pipeline.

Application-level authentication messages, subscriptions, acknowledgements, and responses are regular WebSocket messages and may also be transformed.

The proxy does not interpret application protocols or distinguish control messages defined by an application from ordinary event payloads.

## Proxy Configuration

| Parameter | Default | Description |
|---|---|---|
| `type` | Required | Must be `websocket`. |
| `upstream` | Required | Upstream connection configuration. |
| `downstream` | Optional | Downstream listener configuration. |
| `drain_timeout` | `5s` | Maximum duration of normal-close draining. |
| `downstream_to_upstream.transforms` | Empty | Client-to-server transformations. |
| `upstream_to_downstream.transforms` | Empty | Server-to-client transformations. |

## Upstream Configuration

| Parameter | Default | Description |
|---|---|---|
| `url` | Required | Upstream `ws://` or `wss://` endpoint. |
| `headers` | Empty | Static HTTP handshake headers. |
| `forward_headers` | Empty | Explicit downstream header allowlist. |
| `connect_timeout` | `10s` | Upstream connection establishment timeout. |
| `write_timeout` | `10s` | Maximum duration of each message write. |
| `max_message_size` | `16384` | Maximum incoming message size in bytes. |
| `read_buffer.max_events` | `16` | Maximum queued application messages. |
| `read_buffer.max_bytes` | `16777216` | Maximum queued payload bytes. |
| `tls` | Optional | Upstream TLS configuration. |

## Downstream Configuration

| Parameter | Default | Description |
|---|---|---|
| `listen_address` | `127.0.0.1:8080` | TCP listener address. |
| `path` | `/events` | WebSocket endpoint path. |
| `accept_timeout` | `60s` | Maximum time to wait for a downstream client. |
| `read_header_timeout` | `5s` | HTTP request header timeout. |
| `handshake_write_timeout` | `5s` | HTTP handshake response timeout. |
| `write_timeout` | `10s` | Maximum duration of each message write. |
| `max_message_size` | `16384` | Maximum incoming message size in bytes. |
| `max_header_bytes` | `65536` | HTTP request header size limit. |
| `read_buffer.max_events` | `16` | Maximum queued application messages. |
| `read_buffer.max_bytes` | `16777216` | Maximum queued payload bytes. |
| `origin_patterns` | Empty | Additional allowed origins. |
| `subprotocols` | Empty | Supported WebSocket subprotocols. |
| `require_subprotocol` | `false` | Require a supported subprotocol. |
| `tls` | Optional | Downstream server TLS configuration. |

Connection, acceptance, header-reading, and message-writing timeouts must be positive.

A zero drain timeout, handshake write timeout, or maximum header size selects the corresponding default.

Using port `0` requests an automatically allocated port. The actual endpoint is printed when the proxy initializes.

## Authentication and Header Forwarding

Static upstream credentials can be configured through handshake headers:

```yaml
upstream:
  url: "${UPSTREAM_WS_URL}"

  headers:
    Authorization: "Bearer ${ACCESS_TOKEN}"
    X-Application: EventChaos
```

Alternatively, allow selected downstream request headers to be forwarded upstream:

```yaml
upstream:
  url: "${UPSTREAM_WS_URL}"

  forward_headers:
    - Authorization
    - X-Request-ID
```

Header forwarding is disabled by default.

Header names are matched case-insensitively. Static upstream headers take precedence over forwarded headers with the same name.

Wildcard forwarding, reserved WebSocket handshake headers, and hop-by-hop headers are not supported.

Upstream HTTP redirects are rejected to avoid unintentionally forwarding credentials to another endpoint.

Header forwarding applies only to the initial HTTP handshake. It does not implement dynamic credential refresh.

Use environment variables instead of storing credentials directly in scenario files.

## TLS and Mutual TLS

Upstream and downstream TLS connections are configured independently.

### Upstream TLS

```yaml
upstream:
  url: wss://server.example.com/events

  tls:
    ca_file: certificates/upstream-ca.pem
    cert_file: certificates/upstream-client.pem
    key_file: certificates/upstream-client.key
    server_name: server.example.com
```

Client certificate and private key must be specified together.

Upstream TLS configuration requires a `wss://` endpoint.

Server certificate verification is enabled by default. The optional `insecure_skip_verify` setting disables verification and should only be used in controlled test environments.

### Skipping Upstream TLS Certificate Verification

For local development and controlled testing environments, EventChaos allows upstream TLS certificate verification to be disabled.

```yaml
version: 1
name: websocket-proxy-insecure-tls
seed: 42

proxy:
  type: websocket

  upstream:
    url: wss://localhost:9090/events

    tls:
      insecure_skip_verify: true

  downstream:
    listen_address: "127.0.0.1:8080"
    path: /events

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.2
```

This configuration is useful when connecting to development servers using self-signed or otherwise untrusted certificates.

The upstream connection remains encrypted, but the server certificate and hostname are not verified.

This setting affects only the upstream connection and does not change downstream TLS configuration.

**Security warning:** Disabling certificate verification makes the upstream connection vulnerable to man-in-the-middle attacks. Use this option only in controlled testing environments. Prefer configuring a trusted CA through `ca_file` whenever possible.

### Downstream TLS

```yaml
downstream:
  listen_address: "127.0.0.1:8443"

  tls:
    cert_file: certificates/proxy.pem
    key_file: certificates/proxy.key
```

Providing downstream TLS configuration enables a `wss://` listener.

### Downstream Mutual TLS

```yaml
downstream:
  listen_address: "127.0.0.1:8443"

  tls:
    cert_file: certificates/proxy.pem
    key_file: certificates/proxy.key
    require_client_cert: true
    client_ca_file: certificates/downstream-ca.pem
```

Mutual TLS requires clients to present trusted certificates.

TLS terminates independently at the proxy. Downstream client certificates are not forwarded to the upstream server.

Certificate files are loaded during component initialization, not scenario validation. Relative paths are resolved against the current working directory.


## Origin Validation

Additional origins may be allowed explicitly:

```yaml
downstream:
  origin_patterns:
    - app.example.com
    - "*.internal.example.com"
```

The standard WebSocket origin validation policy applies when no additional patterns are configured.

Origin validation is not a substitute for authentication. Non-browser clients can supply their own Origin headers.

## WebSocket Subprotocols

Supported application protocols may be configured on the downstream endpoint:

```yaml
downstream:
  subprotocols:
    - graphql-transport-ws
    - graphql-ws

  require_subprotocol: true
```

The proxy selects a supported subprotocol offered by the downstream client using server preference order.

Only the selected subprotocol is offered to the upstream server.

If upstream negotiation does not produce the same subprotocol, the proxy terminates without starting a forwarding session.

The proxy does not translate between application protocols or renegotiate an alternative downstream subprotocol.

When `require_subprotocol` is enabled, requests without a supported subprotocol are rejected before the downstream WebSocket upgrade.

## Message Types

Text and binary WebSocket messages are preserved.

Transformers operate on complete application messages, not individual network packets or WebSocket frames.

Ping, Pong, and Close frames are handled independently on each connection and are not passed through transformation pipelines.

WebSocket fragmentation, compression, masking, and TCP packet boundaries are not preserved.

## Buffering and Backpressure

Each connection has an independent bounded read queue.

Reader workers remain active while transformation pipelines are processing events or waiting for delays.

If either read queue exceeds its configured event count or payload size limit, the proxy terminates the affected session rather than silently dropping messages.

The limits apply to queued application messages. They are not a complete bound on process memory consumption.

Message write operations have configurable timeouts.

## Connection Lifecycle

1. Initialize the downstream listener and both directional pipelines.
2. Wait for a downstream WebSocket client.
3. Accept the downstream connection and start its reader.
4. Establish the upstream connection.
5. Start both directional forwarding pipelines.
6. Process messages until the session closes, fails, or is canceled.
7. Release connections and listener resources and produce execution statistics.

Only one downstream session is supported per proxy execution.

Messages received while the upstream connection is being established may be queued within the downstream read buffer.

If the downstream connection closes during upstream establishment, the pending upstream dial is canceled.

## Execution Limits

Proxy scenarios support the same top-level execution limits
as streaming scenarios.

```yaml
limits:
  max_duration: 2m
  max_input_events: 1000
  max_published_events: 1500
```

All event-count limits apply to the entire proxy execution,
not individually to each direction.

Both forwarding pipelines share the same input and publication
budgets while maintaining independent transformer state,
seeds, and execution metrics.

Publication slots are reserved before network writes to
prevent concurrent directions from exceeding the configured
publication limit.

When the input limit is reached, both directions stop
admitting new events. Previously admitted events are processed,
and both active pipelines are flushed while their transports
remain available.

When the publication or duration limit is reached, further
processing is interrupted without flushing pending output.

The duration limit includes waiting for a downstream client,
establishing the upstream connection, and forwarding messages.

Transport-specific timeouts remain active independently of
the scenario duration limit.

Network scheduling determines which direction receives the
remaining event budget. Directional event counts are therefore
not guaranteed to be reproducible across executions.

See [Declarative Scenarios](scenarios.md#execution-limits)
for configuration details.

## Time-based flushing

Each proxy direction supports independent time-based flushing of reorder buffers.

When flush_timeout is configured, incomplete reorder windows can be released without waiting for additional incoming messages.

Each direction maintains its own buffer and flush deadline. A timeout in one direction does not trigger flushing in the opposite direction.

Time-based flushing does not change the proxy shutdown policy. Pending transformer output is not guaranteed to be published during session termination.

## Shutdown Behavior

When a peer sends normal closure code `1000`, the proxy attempts to finish processing messages received from that peer within the configured drain timeout.

Going-away closure code `1001` is propagated without normal-close draining.

Cancellation, transport failures, transformer errors, and explicit proxy closure interrupt forwarding and trigger cleanup.

The proxy attempts to preserve supported WebSocket close codes when closing the opposite connection. Close reason text is not forwarded.

An incomplete reorder window is not automatically flushed on normal peer closure. Reaching the scenario input event limit initiates pipeline flushing while the transport remains available.

## Reproducibility

The scenario seed is used to derive independent seeds for each direction.

Each transformer instance receives a separate deterministic seed.

Identical configurations, seeds, input sequences, and EventChaos versions produce reproducible transformation decisions within each direction.

Network timing, session termination timing, and interactions between the two endpoints are not guaranteed to be deterministic.

## Execution Reports

Generate a machine-readable report:

```bash
eventchaos run scenario.yaml --report report.json
```

Proxy reports include:

- Overall execution status and duration.
- Whether a forwarding session was started.
- Session duration.
- Independent directional seeds.
- Input and published event counts.
- Per-transformer metrics.
- Discarded reader queue statistics.
- Structured session termination information.

Human-readable diagnostics are written to standard error.

Proxy execution does not write application messages to standard output.

See [Execution Reports](reports.md) for the JSON schema and [Execution Metrics](metrics.md) for metric definitions.

## Examples

Ready-to-use examples are available in `examples/scenarios/websocket/`:

| Scenario | Description |
|---|---|
| `proxy-passthrough.yaml` | Bidirectional forwarding without transformations. |
| `proxy-chaos.yaml` | Independent request and response chaos. |
| `proxy-authenticated.yaml` | Explicit authentication header forwarding. |
| `proxy-secure.yaml` | Independent upstream and downstream mutual TLS. |
| `proxy-bounded.yaml` | Bidirectional chaos with shared execution limits. |

## Current Limitations

- One downstream session per execution.
- No automatic upstream or downstream reconnection.
- No transparent session restoration.
- No application protocol translation.
- No dynamic credential refresh.
- No raw WebSocket frame or TCP packet manipulation.
- No automatic flushing of incomplete reorder windows on normal peer closure.
- No concurrent multi-client proxy sessions.

The proxy is intended for controlled testing environments, not as a general-purpose production reverse proxy.

The default listener is restricted to loopback access. External exposure should be protected by appropriate authentication, TLS, network access controls, and connection limits.
