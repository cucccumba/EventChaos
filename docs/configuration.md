# Environment-based Configuration

This document describes the legacy environment-based
configuration mode.

For YAML-based configuration, see
[Declarative Scenarios](scenarios.md).

Legacy configuration is used when EventChaos is
started without command-line arguments.

## Configuration

EventChaos is configured through environment variables or a `.env` file located in the current working directory.

All configuration variables use the `EVENTCHAOS_` prefix.

### Configuration precedence

Configuration values are resolved in the following order, from highest to lowest priority:

1. Environment variables.
2. Values defined in the `.env` file.
3. Built-in default values.

The `.env` file is optional.

### General configuration

| Variable | Type | Default | Description |
|---|---|---|---|
| `EVENTCHAOS_SCENARIO_NAME` | string | `default` | Human-readable scenario name used in execution reports. |
| `EVENTCHAOS_SEED` | int64 | `42` | Random seed used to reproduce transformation decisions. |

### Source configuration

| Variable | Type | Default | Description |
|---|---|---|---|
| `EVENTCHAOS_SOURCE_TYPE` | string | `jsonl` | Input source type. Currently, only `jsonl` is supported. |
| `EVENTCHAOS_SOURCE_PATH` | string | `examples/events.jsonl` | Path to the input JSONL file. |
| `EVENTCHAOS_SOURCE_MAX_EVENT_SIZE` | int | `16777216` | Maximum scanner buffer size in bytes for an input event. Defaults to 16 MiB. |

### Sink configuration

| Variable | Type | Default | Description |
|---|---|---|---|
| `EVENTCHAOS_SINK_TYPE` | string | `stdout` | Output sink type. Currently, only `stdout` is supported. |

### Duplicate transformer

| Variable | Type | Default | Description |
|---|---|---|---|
| `EVENTCHAOS_DUPLICATE_ENABLED` | bool | `true` | Enables event duplication. |
| `EVENTCHAOS_DUPLICATE_PROBABILITY` | float64 | `0.2` | Probability of duplicating an input event. |

### Drop transformer

| Variable | Type | Default | Description |
|---|---|---|---|
| `EVENTCHAOS_DROP_ENABLED` | bool | `true` | Enables event dropping. |
| `EVENTCHAOS_DROP_PROBABILITY` | float64 | `0.05` | Probability of dropping an input event. |

### Reorder transformer

| Variable | Type | Default | Description |
|---|---|---|---|
| `EVENTCHAOS_REORDER_ENABLED` | bool | `true` | Enables window-based event reordering. |
| `EVENTCHAOS_REORDER_WINDOW` | int | `5` | Number of events collected before shuffling. Must be at least 2. |
| `EVENTCHAOS_REORDER_FLUSH_TIMEOUT` | duration | `0s` | Flushes incomplete reorder windows after the configured duration. Zero disables timed flushing. |

### Synchronous delay transformer

| Variable | Type | Default | Description |
|---|---|---|---|
| `EVENTCHAOS_SYNC_DELAY_ENABLED` | bool | `true` | Enables synchronous event delays. |
| `EVENTCHAOS_SYNC_DELAY_PROBABILITY` | float64 | `0.5` | Probability of delaying an input event. |
| `EVENTCHAOS_SYNC_DELAY_MIN` | duration | `100ms` | Minimum event delay. |
| `EVENTCHAOS_SYNC_DELAY_MAX` | duration | `500ms` | Upper bound of the event delay range. |

### Probability values

All probability parameters must be between `0.0` and `1.0`, inclusive.

- `0.0` — the operation is never applied.
- `0.5` — the operation has a 50% probability of being applied.
- `1.0` — the operation is always selected.

Probabilities are evaluated independently for each event received by the corresponding transformer.

### Duration values

Duration parameters use the Go duration format.

Examples:

| Value | Duration |
|---|---|
| `100us` | 100 microseconds |
| `250ms` | 250 milliseconds |
| `2s` | 2 seconds |
| `1m` | 1 minute |
| `1m30s` | 1 minute and 30 seconds |

Both minimum and maximum delays must be non-negative. The maximum delay must be greater than or equal to the minimum delay.

Setting both values to the same duration produces a fixed delay.

### Transformer execution order

Enabled transformers are executed in the following fixed order:

```text
Source
  |
  v
Duplicate
  |
  v
Drop
  |
  v
Reorder
  |
  v
Sync Delay
  |
  v
Sink
```

Disabled transformers are skipped.

Each transformer processes the output of the preceding transformer. Consequently, duplicated events may be dropped, reordered, or delayed independently of their original events.

### Configuration validation

EventChaos validates its configuration before starting a scenario.

Invalid configurations result in an error and prevent execution.

Validation includes:

- Supported source and sink types.
- Non-empty source path.
- Positive maximum event size.
- Valid probability values.
- Reorder window size of at least 2.
- Reorder flush timeout must not be negative.
- Non-negative delay durations.
- Valid minimum and maximum delay range.

Transformer parameters are validated even when the corresponding transformer is disabled.

### Default behavior

All four transformers are enabled by default.

To run EventChaos without introducing any disruptions, explicitly disable every transformer:

```dotenv
EVENTCHAOS_DUPLICATE_ENABLED=false
EVENTCHAOS_DROP_ENABLED=false
EVENTCHAOS_REORDER_ENABLED=false
EVENTCHAOS_SYNC_DELAY_ENABLED=false
```

With all transformers disabled, input events are forwarded directly to the configured sink.
