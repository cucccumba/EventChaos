# EventChaos

[![CI](https://github.com/cucccumba/eventchaos/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/cucccumba/eventchaos/actions/workflows/ci.yml)
[![Codecov](https://codecov.io/gh/cucccumba/eventchaos/branch/main/graph/badge.svg)](https://codecov.io/gh/cucccumba/eventchaos)
[![Go Version](https://img.shields.io/github/go-mod/go-version/cucccumba/eventchaos?logo=go)](https://go.dev/)
[![Go Report Card](https://goreportcard.com/badge/github.com/cucccumba/eventchaos)](https://goreportcard.com/report/github.com/cucccumba/eventchaos)
[![License](https://img.shields.io/github/license/cucccumba/eventchaos)](LICENSE)
[![Release](https://img.shields.io/github/v/release/cucccumba/eventchaos?include_prereleases&sort=semver&logo=github)](https://github.com/cucccumba/eventchaos/releases)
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
- **Declarative scenarios** — define reproducible chaos experiments using YAML.
- **Composable pipelines** — configure transformer order and reuse transformer types.
- **Environment substitution** — parameterize scenarios for different environments.
- **Execution reports** — generate machine-readable JSON reports for CI/CD integration.
- **WebSocket integration** — apply chaos transformations
  to live event streams and deliver events to WebSocket clients.
- **Secure connections** — TLS and mutual TLS support
  for WebSocket sources and sinks.

## How it works

```mermaid
flowchart TD
    A[YAML Scenario] --> B[Scenario Runner]

    B --> C

    subgraph Engine
        C[Source] --> D[Transformer 1]
        D --> E[Transformer 2]
        E --> F[Transformer N]
        F --> G[Sink]
    end

    Engine --> H[Execution Report]
```

Transformers can be enabled or disabled independently.

Currently supported transports:

| Sources | Sinks |
|---|---|
| JSONL file | Standard output |
| WebSocket Client | WebSocket Server |

## Quick Start

Clone the repository:

```bash
git clone https://github.com/cucccumba/EventChaos.git
cd EventChaos
```

Run an example scenario:

```bash
go run ./cmd/eventchaos run examples/scenarios/duplicate.yaml
```

Every input event is duplicated:

```text
Input:   A B C D E
Output:  A A B B C C D D E E
```

Save transformed events and generate an execution report:

```bash
go run ./cmd/eventchaos run examples/scenarios/duplicate.yaml \
  --report report.json > output.jsonl
```

Validate your own scenario:

```bash
go run ./cmd/eventchaos validate scenario.yaml
```

Explore the available commands:

```bash
go run ./cmd/eventchaos help
```

See [Declarative Scenarios](docs/scenarios.md) to create custom chaos experiments.

### WebSocket Output

Stream transformed events to an application over WebSocket:

```bash
go run ./cmd/eventchaos run examples/scenarios/websocket/server-sink.yaml
```

Connect your application or a WebSocket client to
`ws://127.0.0.1:8080/events`.

EventChaos waits for the connection before processing events.

See [WebSocket Integration](docs/websocket.md) for live
streams, secure connections, and relay scenarios.

## Documentation

| Document | Description |
|---|---|
| [Configuration](docs/configuration.md) | Configuration parameters and defaults |
| [Transformers](docs/transformers.md) | Available transformations and their behavior |
| [Execution Metrics](docs/metrics.md) | Execution statistics and interpretation |
| [Declarative Scenarios](docs/scenarios.md) | YAML scenario definitions and execution |
| [Execution Reports](docs/reports.md) | Machine-readable reports and CI/CD integration |
| [WebSocket](docs/websocket.md) | Live WebSocket streams, TLS, reconnection and initialization |
| [Architecture](docs/architecture.md) | Internal design and component contracts |
| [Roadmap](docs/roadmap.md) | Planned features and milestones |

## Project Status

EventChaos is currently in early development.

The core streaming engine and four chaos transformers are implemented.

Upcoming milestones:

- [ ] WebSocket integration and bidirectional chaos proxy.
- [x] Declarative YAML scenarios.
- [ ] Kafka integration.
- [ ] Record and replay.
- [ ] Declarative assertions.
- [ ] Public MVP release.

See the full [Roadmap](docs/roadmap.md) for details.

## Contributing

Bug reports, feature requests, and contributions are welcome.

## License

EventChaos is licensed under the [Apache License 2.0](LICENSE).
