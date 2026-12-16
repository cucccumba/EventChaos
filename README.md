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
- **Secure connections** — independent TLS and mutual TLS support
  for WebSocket sources, sinks, and bidirectional proxies.
- **Bidirectional WebSocket chaos proxy** — inject controlled
  disruptions into both directions of live WebSocket connections.
- **Independent directional pipelines** — configure different
  transformations for client requests and server responses.
- **Authentication forwarding** — explicitly forward selected
  HTTP handshake headers to upstream servers.
- **WebSocket subprotocol negotiation** — preserve compatible
  application protocols across proxied connections.
- **Directional execution reports** — inspect independent
  transformer metrics, connection lifecycle, and termination reasons.

## How it works

### Streaming Mode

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

### Bidirectional Proxy Mode

EventChaos can also operate as a bidirectional WebSocket chaos proxy,
allowing applications to communicate with real upstream servers while
independent transformation pipelines modify application messages in
both directions.

```mermaid
flowchart LR
    C[WebSocket Client]
    S[Upstream Server]

    subgraph EventChaos
        R[Request Pipeline]
        E[Response Pipeline]
    end

    C --> R --> S
    S --> E --> C
```

Each direction maintains independent transformer instances,
random seeds, buffers, and execution metrics.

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

### Bidirectional WebSocket Chaos Proxy

Test an application against a real WebSocket server without
modifying its event processing implementation.

```bash
export UPSTREAM_WS_URL=ws://localhost:9090/events

go run ./cmd/eventchaos run \
  examples/scenarios/websocket/proxy-chaos.yaml \
  --report proxy-report.json
```

Configure your application to connect to:

`ws://127.0.0.1:8080/events`

EventChaos forwards messages in both directions while applying
independent chaos transformations.

For example, delay outgoing requests while duplicating, dropping,
and reordering incoming events.

See [WebSocket Chaos Proxy](docs/websocket-proxy.md) for configuration,
authentication, TLS, execution behavior, and limitations.

## Documentation

| Document | Description |
|---|---|
| [Configuration](docs/configuration.md) | Configuration parameters and defaults |
| [Transformers](docs/transformers.md) | Available transformations and their behavior |
| [Execution Metrics](docs/metrics.md) | Execution statistics and interpretation |
| [Declarative Scenarios](docs/scenarios.md) | YAML scenario definitions and execution |
| [Execution Reports](docs/reports.md) | Machine-readable reports and CI/CD integration |
| [WebSocket](docs/websocket.md) | Live WebSocket streams, TLS, reconnection and initialization |
| [WebSocket Chaos Proxy](docs/websocket-proxy.md) | Bidirectional chaos testing, directional pipelines, security and lifecycle |
| [Proxy Architecture](docs/websocket-proxy-architecture.md) | Internal WebSocket proxy design and component contracts |
| [Architecture](docs/architecture.md) | Internal design and component contracts |
| [Roadmap](docs/roadmap.md) | Planned features and milestones |

## Project Status

EventChaos is currently in early development.

The core streaming engine and four chaos transformers are implemented.

Upcoming milestones:

- [x] WebSocket integration and bidirectional chaos proxy.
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
