# Fault Schedules

Fault schedules control when a transformer is active during
scenario execution.

Common use cases include:

- Allowing a system to warm up before injecting faults.
- Injecting faults for a limited period of time.
- Affecting a specific range of events.
- Observing system recovery after fault injection ends.
- Applying different fault schedules to different transformers.

Schedules are optional and configured independently for each
transformer.

## Quick Start

The following scenario skips the first two events, duplicates
the next two events, and then resumes normal delivery.

```yaml
version: 1
name: scheduled-duplicate
seed: 42

source:
  type: jsonl
  path: examples/events.jsonl

transforms:
  - type: duplicate
    probability: 1.0
    schedule:
      start_after_events: 2
      max_events: 2

sink:
  type: stdout
```

Given the following input:

```text
A B C D E
```

The resulting output is:

```text
A B C C D D E
```

| Event | Schedule state during processing | Result |
|---|---|---|
| A | Pending | Passed through |
| B | Pending | Passed through |
| C | Active | Duplicated |
| D | Active | Duplicated |
| E | Expired | Passed through |

## Configuration

The optional `schedule` block supports the following fields.

| Field | Type | Default | Description |
|---|---|---|---|
| `start_after_events` | Integer | `0` | Number of events to skip before activation |
| `start_after` | Duration | `0s` | Time to wait before activation |
| `max_events` | Integer | `0` | Maximum number of events admitted by the schedule |
| `duration` | Duration | `0s` | Maximum duration of the active window |

A zero value disables the corresponding restriction.

Duration values use Go duration syntax, such as `500ms`,
`10s`, `2m`, or `1h30m`.

### Validation Rules

- Event counts must be non-negative integers.
- Durations must be non-negative.
- `start_after` and `start_after_events` cannot both be positive.
- `max_events` and `duration` can be combined.
- Unknown schedule parameters are rejected.

## Schedule Lifecycle

A schedule has three possible states.

| State | Behavior |
|---|---|
| `pending` | Events bypass the transformer until the activation condition is satisfied |
| `active` | Events are eligible for transformation |
| `expired` | Events bypass the transformer for the remainder of the execution |

## Event-Based Schedules

Event-based schedules are useful for reproducible tests
against recorded event streams.

### Skip the First 100 Events

```yaml
transforms:
  - type: drop
    probability: 0.2
    schedule:
      start_after_events: 100
```

The first 100 events pass through unchanged. All subsequent
events are eligible for dropping.

### Affect Only the First 50 Events

```yaml
transforms:
  - type: duplicate
    probability: 1.0
    schedule:
      max_events: 50
```

Only the first 50 events are duplicated.

### Target a Specific Event Range

```yaml
transforms:
  - type: drop
    probability: 1.0
    schedule:
      start_after_events: 100
      max_events: 20
```

Events 101 through 120 are dropped. All other events pass
through unchanged.

## Time-Based Schedules

Time-based schedules are useful for live streams and
long-running scenarios.

### Warm-Up, Fault Injection, and Recovery

```yaml
transforms:
  - type: drop
    probability: 0.3
    schedule:
      start_after: 30s
      duration: 1m
```

| Elapsed time | Phase | Behavior |
|---|---|---|
| 0–30s | Warm-up | Normal delivery |
| 30–90s | Fault injection | 30% drop probability |
| 90s onward | Recovery | Normal delivery |

The schedule uses elapsed execution time. A new event is
not required to extend or complete the configured time window.

### Temporary Latency

```yaml
transforms:
  - type: sync_delay
    probability: 1.0
    min_delay: 100ms
    max_delay: 500ms
    schedule:
      start_after: 10s
      duration: 30s
```

Events admitted during the active window receive a synchronous
delay between 100 and 500 milliseconds.

## Combining Event and Time Limits

A schedule can combine event-based and time-based restrictions.

```yaml
transforms:
  - type: duplicate
    probability: 1.0
    schedule:
      start_after_events: 100
      max_events: 50
      duration: 10s
```

The transformer:

1. Skips the first 100 events.
2. Activates when event 101 arrives.
3. Duplicates up to 50 events.
4. Expires after 50 admitted events or 10 seconds,
   whichever occurs first.

## Combining Schedules with Conditional Matching

Schedules and `when` conditions can be used together.

The schedule is evaluated before the matcher.

```yaml
transforms:
  - type: duplicate
    probability: 1.0
    schedule:
      start_after_events: 1
      max_events: 3
    when:
      type: payload
      matcher:
        type: json
        match:
          - path: $.type
            expected: ORDER_CREATED
```

Only matching events within the active window are duplicated.

| Event | Type | Schedule | Result |
|---|---|---|---|
| 1 | ORDER_CREATED | Pending | Passed through |
| 2 | ORDER_PAID | Active | Passed through |
| 3 | ORDER_SHIPPED | Active | Passed through |
| 4 | ORDER_CREATED | Active | Duplicated |
| 5 | ORDER_CREATED | Expired | Passed through |

Events admitted by the schedule consume its event budget
even when they do not match the `when` condition.

Similarly, an admitted event consumes the budget even if
the transformer's probability prevents fault injection.

See [Conditional Event Matching](matching.md) for additional
matching options.

## Stateful Transformers

Stateful transformers may retain events while their schedule
is active.

When a reorder schedule expires, buffered events are flushed
and processing continues through the remaining pipeline stages.

```yaml
transforms:
  - type: reorder
    window: 100
    schedule:
      duration: 10s
```

If fewer than 100 events arrive during the active window,
the remaining buffered events are released when the schedule
expires.

Time-based expiration can trigger a flush even while an
interruptible source is waiting for new events.

Subsequent events bypass the expired transformer.

## Reproducibility

Event-based schedules depend on the sequence of events
received by each pipeline stage.

For reproducible scenarios, use a fixed seed, an identical
input stream, and event-based activation and expiration.

Time-based schedules also depend on execution speed,
network latency, and event arrival times. The same seed
does not guarantee that identical events will fall within
the active time window.

## Related Documentation

- [Transformers](transformers.md)
- [Conditional Event Matching](matching.md)
- [Declarative Scenarios](scenarios.md)
- [WebSocket Chaos Proxy](websocket-proxy.md)
- [Execution Metrics](metrics.md)
- [Execution Reports](reports.md)
