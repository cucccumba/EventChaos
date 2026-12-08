# EventChaos

[![CI](https://github.com/cucccumba/eventchaos/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/cucccumba/eventchaos/actions/workflows/ci.yml)
[![Codecov](https://codecov.io/gh/cucccumba/eventchaos/branch/main/graph/badge.svg)](https://codecov.io/gh/cucccumba/eventchaos)
[![Go Version](https://img.shields.io/github/go-mod/go-version/cucccumba/eventchaos?logo=go)](https://go.dev/)
[![Go Report Card](https://goreportcard.com/badge/github.com/cucccumba/eventchaos)](https://goreportcard.com/report/github.com/cucccumba/eventchaos)
[![License](https://img.shields.io/github/license/cucccumba/eventchaos)](LICENSE)
[![Release](https://img.shields.io/github/v/release/cucccumba/eventchaos?include_prereleases)](https://github.com/cucccumba/eventchaos/releases)
[![prek](https://img.shields.io/badge/prek-enabled-brightgreen)](https://github.com/j178/prek)

**Deterministic chaos testing toolkit for event-driven systems.**

EventChaos is a lightweight, transport-agnostic tool for testing the resilience of event-driven applications by injecting controlled and reproducible disruptions into event streams.

Test how your application behaves when events are duplicated, lost, reordered, or delayed.

## Features

- **Duplicate** — simulate repeated event delivery.
- **Drop** — simulate event loss.
- **Reorder** — simulate out-of-order delivery.
- **Sync Delay** — simulate slow event delivery.
- **Deterministic execution** — reproduce transformation decisions using a seed.
- **Execution metrics** — inspect the effects of each transformer.
- **Streaming architecture** — process events incrementally.
- **Transport-agnostic design** — independent source and sink implementations.
- **Zero external dependencies** — built entirely with the Go standard library.

## How it works

```mermaid
flowchart LR
    A[Source] --> B[Duplicate]
    B --> C[Drop]
    C --> D[Reorder]
    D --> E[Sync Delay]
    E --> F[Sink]
```

Transformers can be enabled or disabled independently.

Currently supported transports:

| Sources | Sinks |
|---|---|
| JSONL file | Standard output |

## Quick Start

Clone the repository:

```bash
git clone https://github.com/cucccumba/EventChaos.git
cd EventChaos
```

Create a `.env` file:

```dotenv
EVENTCHAOS_SEED=42

EVENTCHAOS_DUPLICATE_ENABLED=true
EVENTCHAOS_DUPLICATE_PROBABILITY=1.0

EVENTCHAOS_DROP_ENABLED=false
EVENTCHAOS_REORDER_ENABLED=false
EVENTCHAOS_SYNC_DELAY_ENABLED=false
```

Run EventChaos:

```bash
go run ./cmd/eventchaos
```

Every event from the example input file is duplicated:

```text
Input:   A B C D E
Output:  A A B B C C D D E E
```

Save transformed events to a file:

```bash
go run ./cmd/eventchaos > output.jsonl
```

Execution statistics are written separately to standard error.

See the [Quick Start guide](docs/quick-start.md) for detailed instructions.

## Documentation

| Document | Description |
|---|---|
| [Configuration](docs/configuration.md) | Configuration parameters and defaults |
| [Transformers](docs/transformers.md) | Available transformations and their behavior |
| [Execution Metrics](docs/metrics.md) | Execution statistics and interpretation |
| [Architecture](docs/architecture.md) | Internal design and component contracts |
| [Roadmap](docs/roadmap.md) | Planned features and milestones |

## Project Status

EventChaos is currently in early development.

The core streaming engine and four chaos transformers are implemented.

Upcoming milestones:

- [ ] WebSocket integration and bidirectional chaos proxy.
- [ ] Declarative YAML scenarios.
- [ ] Kafka integration.
- [ ] Record and replay.
- [ ] Declarative assertions.
- [ ] Public MVP release.

See the full [Roadmap](docs/roadmap.md) for details.

## Contributing

Bug reports, feature requests, and contributions are welcome.

## License

EventChaos is licensed under the [Apache License 2.0](LICENSE).
