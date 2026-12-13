# Changelog

All notable changes to EventChaos will be documented in this file.

## [Unreleased]

### Compatibility

- Existing environment-based execution remains supported.
- Legacy transformer ordering and seed derivation are preserved.

## [0.1.0-alpha.2] - 2026-12-13

### Added

- Versioned YAML scenario definitions.
- Strict scenario parsing and validation.
- Configurable transformer ordering.
- Multiple instances of the same transformer type.
- Deterministic per-instance seed derivation.
- Source, sink, and transformer factories.
- Declarative scenario execution and resource management.
- Environment variable substitution in YAML scenarios.
- CLI commands for scenario execution and validation.
- Machine-readable JSON execution reports.
- Ready-to-use example scenarios.
- Declarative WebSocket Client Source configuration.
- Custom HTTP handshake headers.
- Configurable connection and initialization timeouts.
- Automatic reconnection with exponential backoff.
- TLS and mutual TLS configuration.
- Sequential WebSocket initialization steps.
- Exact, contains, regex, and JSON response matchers.
- Bounded buffering of events received during initialization.
- WebSocket scenario examples and documentation.
- End-to-end WebSocket scenario integration tests.
- Declarative WebSocket Server Sink configuration.
- Single-client WebSocket server with synchronous publishing.
- Text and binary WebSocket message type preservation.
- Configurable client acceptance and message write timeouts.
- WebSocket server TLS and mutual TLS authentication.
- Configurable WebSocket origin validation.
- Downstream connection lifecycle management.
- Graceful WebSocket connection shutdown.
- Unidirectional WebSocket relay scenarios.
- WebSocket Server Sink examples and integration tests.
- Configurable WebSocket read buffer with
  event count and payload size limits.
- Independent upstream WebSocket reader.
- Downstream disconnect propagation.
- Credential-safe WebSocket connection errors.

### Changed

- YAML scenarios are now the primary configuration method.
- Execution diagnostics include transformer indices.
- Shared `.env` loading for YAML and legacy configuration.
- Scenario runner initializes sinks before sources.
- Sources are initialized only after sink readiness.
- Component cleanup follows reverse initialization order.

## [0.1.0-alpha.1] - 2026-12-08

### Added

- Transport-independent event model.
- Core streaming engine and transformation pipeline.
- JSONL event source and stdout sink.
- Probabilistic event duplication and dropping.
- Deterministic window-based event reordering.
- Context-aware synchronous event delays.
- Seed-based deterministic execution.
- Environment-based configuration and `.env` support.
- Engine-level and per-transformer execution metrics.
- Context cancellation and error handling.
- Unit and integration tests.
- CI workflows and code coverage reporting.
- User and architecture documentation.
