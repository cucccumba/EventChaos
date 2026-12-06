# EventChaos
[![CI](https://github.com/cucccumba/eventchaos/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/cucccumba/eventchaos/actions/workflows/ci.yml)
[![Codecov](https://codecov.io/gh/cucccumba/eventchaos/branch/main/graph/badge.svg)](https://codecov.io/gh/cucccumba/eventchaos)
[![Go Version](https://img.shields.io/github/go-mod/go-version/cucccumba/eventchaos?logo=go)](https://go.dev/)
[![Go Report Card](https://goreportcard.com/badge/github.com/cucccumba/eventchaos)](https://goreportcard.com/report/github.com/cucccumba/eventchaos)
[![License](https://img.shields.io/github/license/cucccumba/eventchaos)](https://github.com/cucccumba/eventchaos/blob/main/LICENSE)
[![Release](https://img.shields.io/github/v/release/cucccumba/eventchaos?include_prereleases)](https://github.com/cucccumba/eventchaos/releases)
[![prek](https://img.shields.io/badge/prek-enabled-brightgreen)](https://github.com/j178/prek)

**Deterministic chaos testing toolkit for event-driven systems.**

EventChaos is a lightweight, transport-agnostic tool designed to test the resilience of event-driven applications by introducing controlled disruptions into event streams.

It helps developers validate idempotency, delivery semantics, and application behavior under non-ideal event delivery conditions.

## Project Status

EventChaos is currently in early development (v0.1.0-alpha.1).

## Features

- Streaming event processing
- Deterministic, seed-based execution
- Probabilistic event duplication
- Probabilistic event dropping
- Window-based event reordering
- Probabilistic synchronous event delays
- Per-transformer execution statistics
- JSONL event source
- Standard output sink
- Environment-based configuration
- Transport-agnostic architecture
- Zero external runtime dependencies

## Roadmap

- Configurable async event delays
- Kafka integration
- WebSocket integration
- YAML scenario configuration
- Declarative assertions
- Machine-readable execution reports
- CI/CD integration
