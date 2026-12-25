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
- **Seeded randomization** — reproduce randomized transformation
  decisions for identical transformer inputs.
- **Transport-agnostic design** — independent source and sink implementations.
- **Declarative scenarios** — define reproducible chaos experiments using YAML.
- **Composable pipelines** — configure transformer order and reuse transformer types.
- **Conditional event matching** — target chaos transformations
  at specific events using payload patterns, regular expressions,
  JSONPath expressions, event metadata, and logical conditions. Protect non-matching
  application messages from individual chaos transformations.
- **Scenario execution limits** — bound streaming and
  bidirectional proxy experiments by duration, input events,
  or successfully published events.
- **Fault schedules** — control when faults are injected using
  event counts and time-based activation windows. Simulate warm-up,
  fault injection, and recovery phases within a single execution.
- **Execution metrics and reports** — inspect the effects of each transformer.
  Generate machine-readable JSON reports for CI/CD integration.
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

## Installation

### Pre-built Binaries

Download the binary for your operating system and architecture
from the [GitHub Releases](https://github.com/cucccumba/EventChaos/releases) page.

Go is not required when using pre-built binaries.

#### Linux / macOS

Rename the downloaded binary and make it executable.

On Linux x86-64:

```bash
mv eventchaos-linux-amd64 eventchaos
chmod +x eventchaos
```

Optionally, install it globally:

```bash
sudo mv eventchaos /usr/local/bin/eventchaos
```

Verify the installation:

```bash
eventchaos help
```

If you skipped the global installation, use `./eventchaos` instead.

#### Windows

On Windows x86-64, rename the downloaded binary:

```powershell
Rename-Item eventchaos-windows-amd64.exe eventchaos.exe
```

Run EventChaos:

```powershell
.\eventchaos.exe help
```

Optionally, add the directory containing `eventchaos.exe`
to your `PATH` environment variable.

### Install from Source

Requires Go 1.27.4 or later.

```bash
go install github.com/cucccumba/eventchaos/cmd/eventchaos@v0.1.0-alpha.4
```

Make sure your Go binary directory is included in `PATH`.

### Build from Source

```bash
git clone https://github.com/cucccumba/EventChaos.git
cd EventChaos
go build -trimpath -o eventchaos ./cmd/eventchaos
```

On Windows:

```powershell
go build -trimpath -o eventchaos.exe ./cmd/eventchaos
```

## Quick Start

Install EventChaos using one of the methods described
in the [Installation](#installation) section.

The following example demonstrates deterministic event duplication.

### Create an Event Stream

Create a file named `events.jsonl`:

```json
{"id":"1","type":"created"}
{"id":"2","type":"updated"}
{"id":"3","type":"deleted"}
```

### Create a Chaos Scenario

Create a file named `scenario.yaml`:

```yaml
version: 1
name: duplicate-delivery
description: Simulate at-least-once event delivery
seed: 42

source:
  type: jsonl
  path: events.jsonl

transforms:
  - type: duplicate
    probability: 1.0

sink:
  type: stdout
```

### Run the Scenario

```bash
eventchaos run scenario.yaml
```

Every input event is duplicated:

```text
Input:   A B C
Output:  A A B B C C
```

Save transformed events and generate an execution report:

```bash
eventchaos run scenario.yaml --report report.json > output.jsonl
```

Validate your scenario:

```bash
eventchaos validate scenario.yaml
```

Explore the available commands:

```bash
eventchaos help
```

On Windows, use `.\eventchaos.exe` if the binary is not
available in `PATH`.

On Linux or macOS, use `./eventchaos` when running a local binary.

See [Declarative Scenarios](docs/scenarios.md) to create
custom chaos experiments.

### Target Specific Events

Use a `when` condition to apply transformations only
to selected events.

Replace the transformer configuration with:

```yaml
transforms:
  - type: duplicate
    probability: 1.0
    when:
      type: payload
      matcher:
        type: json
        match:
          - path: $.type
            expected: updated
```

Only events of type `updated` will be duplicated.

Given the event stream from the previous example,
the resulting output is:

```json
{"id":"1","type":"created"}
{"id":"2","type":"updated"}
{"id":"2","type":"updated"}
{"id":"3","type":"deleted"}
```

Conditional matching is supported by all available
transformers in both streaming and proxy scenarios.

See [Conditional Event Matching](docs/matching.md)
for additional examples.

### Fault Schedules

Control when a transformer becomes active and how long
it affects the event stream.

For example, simulate a temporary degradation followed
by automatic recovery:

```yaml
transforms:
  - type: drop
    probability: 0.3
    schedule:
      start_after: 30s
      duration: 1m
```

| Phase | Duration | Behavior |
|---|---|---|
| Warm-up | First 30 seconds | Normal delivery |
| Fault injection | Next 60 seconds | 30% drop probability |
| Recovery | Remaining execution | Normal delivery |

Schedules can also target specific event ranges:

```yaml
transforms:
  - type: duplicate
    probability: 1.0
    schedule:
      start_after_events: 100
      max_events: 20
```

Only events 101 through 120 are duplicated.

See [Fault Schedules](docs/fault-schedules.md) for configuration
details and additional examples.

### Example Scenarios

The repository includes ready-to-use scenarios for recorded
and live event stream - examples/scenarios/

### WebSocket Output

Stream transformed events to an application over WebSocket:

```bash
eventchaos run examples/scenarios/websocket/server-sink.yaml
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

eventchaos run \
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

## Live Demo

See EventChaos in action with a complete WebSocket chaos
testing experiment.

The demo includes a WebSocket server, an event-generating
script, a monitoring client, and a reproducible chaos scenario.

[Try the WebSocket Chaos Demo](examples/demo/README.md)

## Documentation

| Document | Description |
|---|---|
| [Configuration](docs/configuration.md) | Configuration parameters and defaults |
| [Transformers](docs/transformers.md) | Available transformations and their behavior |
| [Conditional Event Matching](docs/matching.md) | Targeted fault injection, payload and metadata matchers, JSONPath, and logical conditions |
| [Fault Schedules](docs/fault-schedules.md) | Event-based and time-based fault injection, activation windows, and recovery testing |
| [Execution Metrics](docs/metrics.md) | Execution statistics and interpretation |
| [Declarative Scenarios](docs/scenarios.md) | YAML scenario definitions and execution |
| [Execution Reports](docs/reports.md) | Machine-readable reports and CI/CD integration |
| [WebSocket](docs/websocket.md) | Live WebSocket streams, TLS, reconnection and initialization |
| [WebSocket Chaos Proxy](docs/websocket-proxy.md) | Bidirectional chaos testing, directional pipelines, security and lifecycle |
| [Architecture](docs/architecture.md) | Internal design and component contracts |
| [Roadmap](docs/roadmap.md) | Planned features and milestones |

## Project Status

EventChaos is currently in early development.

The core streaming engine and four chaos transformers are implemented.

Upcoming milestones:

- [x] WebSocket integration and bidirectional chaos proxy.
- [x] Declarative YAML scenarios.
- [x] Conditional event matching.
- [x] Event-based and time-based fault schedules.
- [ ] Targeted Chaos Injection
- [ ] Scenario Validation & Observability
- [ ] Kafka integration.
- [ ] Record and replay.
- [ ] Public MVP release.

See the full [Roadmap](docs/roadmap.md) for details.

## Contributing

Bug reports, feature requests, and contributions are welcome.

## License

EventChaos is licensed under the [Apache License 2.0](LICENSE).
