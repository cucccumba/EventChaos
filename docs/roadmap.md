# Roadmap

EventChaos aims to become a transport-agnostic chaos testing toolkit for recorded and live event streams.

## M1 — Core Streaming Engine

**Status: Completed**

- [x] Transport-independent event model.
- [x] Streaming engine and transformation pipeline.
- [x] JSONL source and stdout sink.
- [x] Duplicate and Drop transformers.
- [x] Seed-based deterministic execution.
- [x] Environment-based configuration.

## M2 — Chaos Transformers

**Status: Completed**

- [x] Window-based event reordering.
- [x] Context-aware synchronous delays.
- [x] Per-transformer execution metrics.
- [x] Pipeline integration tests.

## M3 — WebSocket Integration

**Status: Completed**

- [x] WebSocket Client Source.
- [x] WebSocket Server Sink.
- [x] Bidirectional WebSocket Chaos Proxy.
- [x] Custom headers and upstream authentication.
- [x] Initial subscription messages.
- [x] Automatic reconnection with exponential backoff
  for standalone sources.
- [x] TLS and mutual TLS for sources and sinks.
- [x] Extended scenario connection lifecycle management.
- [x] Scenario execution limits.
- [x] Time-based flushing of buffered events.

## M4 — Declarative Scenarios

**Status: Completed**

- [x] YAML-based scenario configuration.
- [x] Configurable transformer ordering.
- [x] Component factories.
- [x] Environment variable substitution.
- [x] CLI improvements.
- [x] Machine-readable execution reports.

## M5 — Kafka Integration

**Status: Planned**

- Kafka Source and Sink.
- Consumer group configuration.
- Offset management.
- Message key and header preservation.
- TLS and SASL authentication.

## M6 — Record & Replay

**Status: Planned**

- JSONL Sink.
- Recording live event streams.
- Replaying recorded events.
- Configurable replay timing.
- Reproducible failure scenarios.

## M7 — Declarative Assertions

**Status: Planned**

- Configurable application state assertions.
- HTTP endpoint validation.
- Database state validation.
- Automated scenario evaluation.
- CI/CD integration.

## M8 — Public MVP Release

**Status: Planned**

- Docker images and distribution binaries.
- Executable integration examples.
- Comprehensive user documentation.
- Performance benchmarks.
- Public `v0.1.0` release.

## Future directions

- Asynchronous event delays.
- Burst and rate-based transformations.
- Event payload modification.
- Additional messaging transports.
- Extended observability.

The roadmap is subject to change based on practical use cases, community feedback, and architectural requirements.
