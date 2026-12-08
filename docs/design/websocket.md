# WebSocket Transport Design

## Scope

- WebSocket Client Source.
- WebSocket Server Sink.
- Bidirectional WebSocket Chaos Proxy.

## Dependency

WebSocket communication uses `github.com/coder/websocket`.

The engine and transformer packages remain independent of the WebSocket library.

## Design decisions

- Existing Source and Sink interfaces remain unchanged.
- WebSocket payloads are processed without format-specific decoding.
- Message types are preserved using reserved event metadata.
- Connection lifecycle is managed outside the engine.
- Each proxy session owns its connections, pipeline, and transformer instances.
- Server-to-client messages pass through the chaos pipeline.
- Client-to-server messages are forwarded unchanged.
- Proxy session failures terminate both connections.
- Automatic reconnection is supported for standalone sources.
- Transport control messages are handled separately from event transformations.
- Message size limits and bounded buffering are enforced.

## Execution model

Pipeline processing remains sequential.

Connection management and message forwarding may use dedicated goroutines.

Timed flushing and execution limits will extend the engine to support continuous event streams.

## Initial limitations

- No chaos transformations in the client-to-server direction.
- No transparent upstream session restoration.
- No application-specific protocol interpretation.
- No asynchronous event delays.
