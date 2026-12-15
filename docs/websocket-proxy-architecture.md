# EC-WS-PROXY-001 — Architecture contract

## Responsibilities

A WebSocket proxy owns a listening downstream endpoint, one upstream
connection, and a single active session. It is **not** a composition of
the existing Source and Sink: it uses shared WebSocket transport primitives
and independent directional pipelines.

```text
downstream client  --requests--> [downstream_to_upstream] --> upstream server
downstream client <--events---- [upstream_to_downstream] <-- upstream server
```

The initial implementation supports one active downstream session at a
time. No automatic upstream reconnect or session restoration is performed.

## Transport primitives

- `transport/websocket.Reader`: independent bounded read queue per socket;
  read loop remains active while the consumer is delayed, so ping/pong
  can be serviced. Reading stops on error or queue overflow.
- `transport/websocket.Dial`: credential-safe top-level diagnostics and
  a typed error with HTTP status and original cause.
- `transport/websocket.ToEvent` and `FromEvent`: preserve application
  message type through `eventchaos.websocket.message_type`.
- TLS and HTTP-client helpers remain in `internal/transport`.

The current source retains its own reconnect and initialization policy;
these are not implicitly inherited by the proxy.

## Planned Proxy API

```go
type Options struct {
    Upstream   UpstreamOptions
    Downstream DownstreamOptions
}
```

The exact exported API will be finalized before EC-WS-PROXY-002. A
session will own both WebSocket connections, a cancellation cause,
two independently instantiated pipelines, metrics and workers.
Only one reader and one writer may operate per direction. All writes
have bounded timeouts. Each connection has a bounded read queue.

## Session lifecycle (planned)

1. Accept downstream handshake and reserve the single session slot.
2. Start the downstream reader and establish the upstream WebSocket with a
   bounded dial timeout. The reader services ping/pong and queues application
   messages during the handshake. Its termination cancels the pending dial.
3. Start the upstream reader and both forwarding pipelines. Downstream
   forwarding consumes the same queue that was filled during the handshake.
4. When a peer sends close code 1000, stop forwarding to that peer. Finish
   processing its in-flight message and read queue through the usual pipeline
   before propagating the close to the remaining peer. A single drain timeout
   (five seconds by default) covers all remaining transforms and writes.
   Expiry ends the session with a `drain_timeout` error.
   Code 1001 (going away) propagates immediately. Transport and transformer
   failures, external cancellation, and explicit proxy closure interrupt a drain.
5. Preserve valid WebSocket close codes where possible and report the
   initiating cause. Normal shutdown must not be reported as a failure.

The implementation must distinguish expected close from unexpected
failure; a local context cancellation should stop both loops.
A close frame is not transformed; application-level acknowledgements
are regular messages and may be transformed.

## Direction contract

| Direction | Input | Output | Pipeline |
| --- | --- | --- | --- |
| downstream_to_upstream | downstream reader | upstream writer | independent |
| upstream_to_downstream | upstream reader | downstream writer | independent |

No transforms means application-message passthrough. Pipeline order is
preserved within a direction except when a configured chaos transform
explicitly changes it. Seeds must be derived independently and
deterministically from the scenario seed and fixed direction labels.
Shared mutable transformer instances are not allowed.

## Important constraints for follow-up tasks

- The engine flushes its pipeline at EOF. The proxy returns the terminal
  WebSocket error after the read queue drains. A partial reorder window
  therefore stays buffered on closure, including code 1000.
- Reader queue overflow currently **fails the connection** rather than
  blocking producers or dropping individual events. This policy is retained
  for the initial proxy; make it configurable only in a separate change.
- The reader's `Run` uses a background read context, so the session
  owner must close the socket to end it. `Reader.Next(ctx)` cancellation
  alone does not stop `Run`.
- Application-level message preservation is not raw frame transparency:
  compression, fragmentation and ping/pong frames are not replayed.
- Avoid logging full upstream URLs, headers or underlying dial errors
  without redaction; they may contain credentials.

## Definition of done for EC-WS-PROXY-001

- Source uses shared transport Reader and Dial while maintaining its
  existing behavior, reconnect policy, and error identity.
- Shared transport tests cover message types, queue overflow,
  cancellation, and credential-safe dial errors.
- Both transports can be independently created for the future proxy.
- No Proxy runtime, YAML config or directional metrics are shipped yet.
- `go test ./...` and `go test -race ./...` pass before merging.
