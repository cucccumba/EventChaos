# Changelog

All notable changes to EventChaos will be documented in this file.

## [Unreleased]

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

### Changed

- YAML scenarios are now the primary configuration method.
- Execution diagnostics include transformer indices.
- Shared `.env` loading for YAML and legacy configuration.

### Compatibility

- Existing environment-based execution remains supported.
- Legacy transformer ordering and seed derivation are preserved.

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
