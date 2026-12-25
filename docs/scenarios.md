# Declarative Scenarios

EventChaos supports versioned YAML scenarios for defining reproducible chaos experiments.

Scenarios describe the event source, an ordered transformation pipeline, and the output sink.

## Quick Start

```bash
eventchaos run examples/scenarios/duplicate.yaml
```

Validate a scenario without executing it:

```bash
eventchaos validate examples/scenarios/duplicate.yaml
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
| `limits` | No | Optional scenario execution limits. |

An empty or omitted transformer list forwards events without modifications.

## Execution Limits

Both streaming and proxy scenarios support optional execution
limits through the top-level `limits` configuration.

```yaml
limits:
  max_duration: 5m
  max_input_events: 10000
  max_published_events: 15000
```

| Parameter | Default | Description |
|---|---|---|
| `max_duration` | Unlimited | Maximum scenario execution duration. |
| `max_input_events` | Unlimited | Maximum number of events admitted for processing. |
| `max_published_events` | Unlimited | Maximum number of successfully published events. |

All limits are independent and optional. Omit a parameter to leave
it unlimited.

Duration values use Go duration syntax, such as `500ms`, `30s`,
`5m`, or `1h30m`.

Event-count limits must be positive integers representable as
unsigned 64-bit integers. Explicit zero, negative values, and
overflowing values are rejected.

### Event Counting

Input events are counted when admitted for processing,
even if a transformer subsequently drops them.

Published events are counted after a successful sink or
WebSocket write. Duplicated events and events emitted during
pipeline flushing count individually.

WebSocket control frames and messages waiting in reader queues
do not consume event budgets.

### Termination Behavior

- Reaching the input event limit stops further input admission,
  completes admitted work, and flushes the active pipelines.
- Reaching the published event limit stops further processing
  and discards pending output.
- Reaching the duration limit cancels context-aware operations,
  including transport initialization, reads, writes,
  transformer delays, and pipeline flushing.

The duration limit starts after scenario validation and before
component initialization.

Resource cleanup and report generation may complete after the
execution deadline. Operations that do not support context
cancellation, such as a blocked standard output write, may also
delay termination.

Event-count limits alone do not bound execution time when a
source is idle or an operation is blocked.

Reaching an execution limit is considered successful
completion rather than an execution error.

The duration and publication limits remain active throughout
input-limit and end-of-stream flushing.

See [Execution Reports](reports.md) for termination reasons
and exit codes.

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
| `reorder` | `window`, `flush_timeout` | `5`, `0s` |
| `sync_delay` | `probability`, `min_delay`, `max_delay` | `0.5`, `100ms`, `500ms` |

See [Transformers](transformers.md) for detailed behavior and constraints.

### Conditional Event Matching

All transformers support an optional `when` condition
that restricts which events are eligible for transformation.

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
            expected: ORDER_CREATED
```

Events that do not satisfy the condition pass through
the transformer unchanged.

See [Conditional Event Matching](matching.md) for supported
matchers and configuration options.

### Fault Schedules

All transformers support an optional `schedule` block
that controls activation and expiration.

```yaml
transforms:
  - type: drop
    probability: 0.5
    schedule:
      start_after: 30s
      duration: 1m
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `start_after_events` | Integer | `0` | Events to skip before activation |
| `start_after` | Duration | `0s` | Time to wait before activation |
| `max_events` | Integer | `0` | Maximum number of admitted events |
| `duration` | Duration | `0s` | Maximum active window duration |

`start_after` and `start_after_events` are mutually
exclusive when positive.

When both `duration` and `max_events` are configured,
the first limit reached expires the schedule.

Schedules can be combined with conditional matching.
For each incoming event, the transformer evaluates:

1. Schedule eligibility.
2. Conditional matching.
3. Transformation logic.

Events admitted by the schedule consume its event budget
even when the condition does not match.

See [Fault Schedules](fault-schedules.md) for lifecycle
details and additional examples.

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

A fixed seed produces reproducible random decisions for
an identical sequence of transformer inputs.

Event-based schedules are deterministic when each pipeline
stage receives the same sequence of events.

Time-based schedules depend on execution speed, event
arrival times, and system load. Identical seeds do not
guarantee that the same events will fall within an active
time window.

For reproducible fault injection against recorded streams,
prefer event-based schedules and a fixed seed.

Execution duration and external transport behavior are
not guaranteed to be deterministic.

## Execution Reports

Generate a machine-readable execution report:

```bash
eventchaos run scenario.yaml --report report.json
```

See [Execution Reports](reports.md) for the report format.

## Examples

Ready-to-use scenarios are available in [examples/scenarios](../examples/scenarios/).
