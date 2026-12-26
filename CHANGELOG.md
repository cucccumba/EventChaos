# Changelog

All notable changes to EventChaos will be documented in this file.

## [Unreleased]

## [0.1.0-alpha.5] - 2026-12-26

### Added

- Conditional event matching for all supported transformers.
- Optional `when` conditions in declarative YAML scenarios.
- Exact, contains, regex, and JSONPath matching.
- Event payload, key, ID, and header matchers.
- Composable AND, OR, and NOT matching conditions.
- Independent conditional transformations in bidirectional
  WebSocket proxy pipelines.
- Per-transformer matching and skipped-event metrics.
- Matching statistics in text and JSON execution reports.
- Strict validation of nested matcher configurations.
- Fault schedules for all supported transformers.
- Optional `schedule` configuration in declarative YAML scenarios.
- Event-based activation and expiration using
  `start_after_events` and `max_events`.
- Time-based activation and expiration using
  `start_after` and `duration`.
- Combined event-count and time-based expiration limits.
- Independent fault schedules for each transformer and
  WebSocket proxy direction.
- Automatic flushing of buffered reorder events upon
  schedule expiration, including idle streams.
- Integration of fault schedules with conditional event matching.
- Per-transformer schedule state and event counters.
- Schedule statistics in text and JSON execution reports.
- Runnable examples for event-based fault injection and
  time-based WebSocket recovery testing.

### Changed

- Extended JSON response matching with JSONPath expressions,
  array selection, and filters.

### Compatibility

- Existing scenarios without `when` retain their original behavior.
- Existing transformer ordering and deterministic seed
  derivation are preserved.
- Legacy WebSocket initialization matcher configurations
  remain supported.
- Legacy environment-based execution remains supported.
- Added `conditional`, `matched_events`, and `skipped_events`
  fields to JSON report schema version 1.
- Existing scenarios without `schedule` retain their original
  transformation behavior.
- Schedule statistics are exposed as additional fields
  in execution reports.

## [0.1.0-alpha.4] - 2026-12-20

### Added

- Configurable scenario execution duration limits.
- Input and published event-count limits.
- Shared execution budgets for bidirectional WebSocket proxies.
- Concurrency-safe publication slot reservation.
- Graceful input-limit shutdown and pipeline flushing.
- Unified execution termination reasons in JSON reports.
- Execution limit unit and integration tests.
- Optional time-based flushing of incomplete reorder windows.
- Asynchronous deadline-aware event reading.
- Independent flush timers for bidirectional WebSocket proxy pipelines.
- Configurable flush_timeout in declarative YAML scenarios.

### Changed

- Scenario duration limits include transport initialization
  and downstream client acceptance.
- Successful execution-limit completion returns exit code `0`.
- Proxy discarded-read metrics now include events discarded before pipeline admission.
- Normal WebSocket peer closure now triggers final pipeline
  flushing in the direction of the remaining connected peer.
- Graceful close draining includes pending transformer output
  and respects execution limits and drain timeouts.

### Compatibility

- Existing scenarios remain unlimited unless execution limits
  are explicitly configured.
- Added the `termination_reason` field to JSON report schema
  version 1.
- Legacy EVENTCHAOS_REORDER_FLUSH_TIMEOUT environment configuration.

## [0.1.0-alpha.3] - 2026-12-16

### Added

- Bidirectional WebSocket chaos proxy.
- Independent client-to-server and server-to-client
  transformation pipelines.
- Deterministic directional seed derivation.
- Independent reader queues and transformer state.
- Explicit upstream authentication header forwarding.
- Static upstream header precedence.
- Independent upstream and downstream TLS and mutual TLS.
- Downstream origin validation.
- WebSocket subprotocol negotiation and compatibility checks.
- Configurable connection, acceptance, handshake,
  write, and drain timeouts.
- Structured session termination information.
- Declarative YAML proxy scenarios.
- Dynamic downstream listener port allocation.
- Proxy startup endpoint diagnostics.
- Directional execution metrics and JSON reports.
- Bidirectional proxy scenario examples.
- End-to-end proxy integration and security tests.

### Changed

- Scenario runner supports streaming and proxy execution modes.
- Shared TLS configuration factories.
- Shared WebSocket transport primitives.
- Extended WebSocket connection lifecycle management.
- Improved WebSocket handshake security and credential-safe
  diagnostics.

### Compatibility

- Existing environment-based execution remains supported.
- Legacy transformer ordering and seed derivation are preserved.
- Existing streaming scenarios remain supported.
- Existing streaming JSON report format is preserved.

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
