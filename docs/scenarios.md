# Declarative Scenarios

EventChaos supports versioned YAML scenarios for defining reproducible chaos experiments.

Scenarios describe the event source, an ordered transformation pipeline, and the output sink.

## Quick Start

```bash
go run ./cmd/eventchaos run examples/scenarios/duplicate.yaml
```

Validate a scenario without executing it:

```bash
go run ./cmd/eventchaos validate examples/scenarios/duplicate.yaml
```

## Execution Modes

EventChaos supports two execution models:

- Streaming scenarios use a source, an ordered transformation
  pipeline, and a sink.
- Proxy scenarios establish independent bidirectional
  transformation pipelines between connected applications.

## Streaming Scenarios

```yaml
version: 1
name: duplicate-delivery
description: Simulate repeated event delivery
seed: 42

source:
  type: jsonl
  path: examples/events.jsonl

transforms:
  - type: duplicate
    probability: 1.0

sink:
  type: stdout
```

### Proxy Scenarios

```yaml
version: 1
name: websocket-proxy
seed: 42

proxy:
  type: websocket

  upstream:
    url: "${UPSTREAM_WS_URL}"

  downstream:
    listen_address: "127.0.0.1:8080"

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.2
```

The `proxy` configuration is mutually exclusive with `source`,
`transforms`, and `sink`.

Each proxy direction has its own ordered transformer list.

See [WebSocket Chaos Proxy](websocket-proxy.md) for the complete
configuration reference.


| Field | Required | Description |
|---|---|---|
| `version` | Yes | Scenario schema version. Currently `1`. |
| `name` | Yes | Human-readable scenario name. |
| `description` | No | Optional scenario description. |
| `seed` | No | Random seed. Defaults to `42`. |
| `source` | Streaming only | Event source configuration. |
| `transforms` | No | Ordered list of transformers. |
| `sink` | Streaming only | Event sink configuration. |
| `proxy` | Proxy only | Event sink configuration. |

An empty or omitted transformer list forwards events without modifications.

## Sources

### JSONL

```yaml
source:
  type: jsonl
  path: examples/events.jsonl
  max_event_size: 16777216
```

| Parameter | Default | Description |
|---|---|---|
| `path` | Required | Input JSONL file path. |
| `max_event_size` | `16777216` | Maximum scanner buffer size in bytes. |

Relative paths are resolved against the current working directory.

### WebSocket

EventChaos supports live WebSocket streams with custom
headers, TLS, automatic reconnection, initialization
messages, and response matchers.

See [WebSocket Integration](websocket.md).

## Sinks

### Standard Output

```yaml
sink:
  type: stdout
```

Events are written to standard output as raw payloads
followed by a newline.

JSON payloads can be consumed as JSONL when each payload
contains a single JSON document without embedded newlines.

### WebSocket

The WebSocket Server Sink delivers transformed events
to a connected downstream WebSocket client.

```yaml
sink:
  type: websocket
  listen_address: "127.0.0.1:8080"
  path: /events
```

The sink waits for a downstream connection before the
scenario initializes its source.

Text and binary messages, TLS, mutual TLS, configurable
timeouts, and origin validation are supported.

See [WebSocket Integration](websocket.md) for configuration
parameters and connection lifecycle details.

## Transformers

Transformers are executed in declaration order.

The same transformer type may appear multiple times. Each instance maintains independent state and receives a deterministic seed derived from the scenario seed.

| Type | Parameters | Defaults |
|---|---|---|
| `duplicate` | `probability` | `0.2` |
| `drop` | `probability` | `0.05` |
| `reorder` | `window` | `5` |
| `sync_delay` | `probability`, `min_delay`, `max_delay` | `0.5`, `100ms`, `500ms` |

See [Transformers](transformers.md) for detailed behavior and constraints.

## Environment Variable Substitution

Scenario values may reference environment variables:

```yaml
source:
  type: jsonl
  path: "${EVENTS_PATH:-examples/events.jsonl}"

transforms:
  - type: duplicate
    probability: ${DUPLICATE_PROBABILITY:-0.2}
```

Supported expressions:

| Expression | Behavior |
|---|---|
| `${VAR}` | Resolves an environment variable. Fails if it is not set. |
| `${VAR:-default}` | Uses the default if the variable is unset or empty. |
| `$$` | Escapes a dollar sign. |

Substitution is applied to scalar values, not mapping keys.

Quoted values remain strings. Unquoted values may be interpreted as integers, floating-point numbers, or booleans.

Environment variable values are not recursively expanded.

The CLI optionally loads a `.env` file from the current working directory. Existing process environment variables take precedence.

## Validation

EventChaos validates scenarios before initializing components.

Validation rejects unsupported schema versions, unknown component types, unknown parameters, invalid parameter types, and invalid parameter values.

The `validate` command checks the configuration without opening external resources.

## Reproducibility

A scenario with the same seed, transformer configuration, and input event sequence produces reproducible transformation decisions.

Changing transformer order may change the derived random seeds.

Execution duration and external transport behavior are not guaranteed to be deterministic.

## Execution Reports

Generate a machine-readable execution report:

```bash
go run ./cmd/eventchaos run scenario.yaml --report report.json
```

See [Execution Reports](reports.md) for the report format.

## Examples

Ready-to-use scenarios are available in [examples/scenarios](../examples/scenarios/).
