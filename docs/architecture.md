# Architecture

EventChaos uses a transport-agnostic streaming architecture. The processing engine is independent of event sources, sinks, and transformer implementations.

## Overview

```text
Source ──> Engine ──> Pipeline ──> Sink
                         │
                         ├── Duplicate
                         ├── Drop
                         ├── Reorder
                         └── Sync Delay
```

The engine coordinates event processing, while the pipeline applies transformations in sequence.

## Project structure

```text
cmd/eventchaos/    Application entry point (CLI)
internal/
├── config/        Configuration loading and validation
├── engine/        Processing engine and pipeline
├── env/           .env config injection
├── event/         Transport-independent event model
├── factory/       Building declarative scenario
├── metrics/       Transformer operation metrics
├── proxy/         Bidirectional proxy implementations
├── report/        Execution report
├── runner/        Declarative scenario runner
├── scenario/      Scenario definition, validation and parsing
├── sink/          Event sink implementations
├── source/        Event source implementations
└── transform/     Transformer implementations
├── transport/     Shared transport primitives
```

## Component contracts

### Source

Provides events to the engine.

```go
type Source interface {
    Next(ctx context.Context) (event.Event, error)
}
```

A finite source returns `io.EOF` when exhausted.

### Transformer

Processes events and exposes operation metrics.

```go
type Transformer interface {
    Name() string
    Apply(ctx context.Context, e event.Event) ([]event.Event, error)
    Flush(ctx context.Context) ([]event.Event, error)
    Metrics() metrics.TransformerMetrics
}
```

A transformer can return zero, one, or multiple events. Buffered events can be released through `Flush()`.

### Sink

Receives transformed events.

```go
type Sink interface {
    Publish(ctx context.Context, e event.Event) error
}
```

## Event model

All components operate on a common event representation:

```go
type Event struct {
    ID        string
    Key       []byte
    Payload   []byte
    Headers   map[string][]byte
    Timestamp time.Time
}
```

The event model is independent of transport protocols and payload formats.

`Event.Clone()` creates an independent copy of mutable event data.

## Execution model

EventChaos currently uses synchronous, sequential processing.

1. The engine reads an event from the source.
2. The pipeline applies each transformer in order.
3. Every returned event continues through downstream transformers.
4. The resulting events are published to the sink.
5. The engine reads the next input event.

Each publish completes before the engine requests another event. The WebSocket
source reads its connection independently into a bounded FIFO so upstream
control frames are serviced while the pipeline is busy. See the
[WebSocket source configuration](websocket.md#source-configuration) for its overflow policy.

### Pipeline flushing

When the source returns `io.EOF`, the engine flushes the pipeline.

Transformers are flushed in execution order. Events returned by a transformer during flushing pass through all subsequent transformers before reaching the sink.

Cancellation and execution errors terminate processing without automatic flushing.

## Declarative Scenario Execution

Declarative scenarios provide a configuration-driven execution layer above the core streaming engine.

```mermaid
flowchart TD
    A[CLI] --> B[Scenario Runner]
    B --> C[Scenario Loader]
    C --> D[Environment Substitution]
    D --> E[Scenario Validation]
    E --> F[Component Factories]
    F --> G[Engine]
    G --> H[Execution Result]
    H --> I[Execution Report]
```

### Proxy Execution Model

The scenario runner supports independent streaming and proxy
execution modes.

```mermaid
flowchart TD
    A[Validated Scenario] --> B[Runner]

    B --> C[Streaming Execution]
    B --> D[Proxy Execution]

    C --> E[Source]
    E --> F[Engine and Pipeline]
    F --> G[Sink]

    D --> H[WebSocket Proxy]
    H --> I[Downstream-to-Upstream Engine]
    H --> J[Upstream-to-Downstream Engine]

    G --> K[Execution Result]
    I --> K
    J --> K
```

The proxy owns both WebSocket connections and their shared
session lifecycle.

Each direction uses an independent engine, pipeline,
reader queue, and transformer state.

Transport-specific lifecycle management remains outside
the core engine.

See [WebSocket Proxy Architecture](websocket-proxy-architecture.md)
for implementation details.

### Component Responsibilities

| Package | Responsibility |
|---|---|
| `scenario` | Scenario model, YAML parsing, environment substitution, and validation. |
| `factory` | Component construction from validated configurations. |
| `runner` | Scenario orchestration and resource lifecycle management. |
| `engine` | Transport-independent event processing. |
| `report` | Versioned machine-readable execution reports. |
| `env` | Optional environment file loading. |

The engine remains independent of configuration formats, component factories, CLI commands, and report serialization.

Resource ownership is managed by the scenario runner. Component factories return cleanup functions that are executed when a scenario completes or fails.

The legacy environment-based execution path preserves its existing transformer ordering and random seed derivation.

### Component Readiness

The scenario runner constructs the sink before the source.

Sinks may expose an optional readiness contract. The
WebSocket Server Sink uses this contract to wait for a
downstream client before source initialization begins.

Component cleanup functions are registered immediately
after successful construction and executed in reverse
initialization order.

This keeps connection lifecycle management outside
the transport-independent engine.

## Determinism

Each randomized transformer receives a dedicated pseudo-random number generator initialized with a seed derived from the scenario seed.

Identical input sequences, configuration, seeds, and EventChaos versions produce reproducible transformation decisions during successful execution.

Actual execution timing is not guaranteed to be identical.

## Extensibility

New sources, sinks, and transformers can be implemented independently by satisfying their respective interfaces and registering them in the application.

The engine does not depend on concrete component implementations.

Future transport integrations, including Kafka, will require additional connection lifecycle management while preserving the separation between transport and event processing.
