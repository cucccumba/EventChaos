# Execution Metrics

EventChaos collects engine-level and per-transformer statistics. Execution reports are written to `stderr`, keeping the event stream on `stdout` separate.

## Engine metrics

| Metric | Description |
|---|---|
| `InputEvents` | Number of events admitted into the pipeline. |
| `PublishedEvents` | Number of events successfully published to the sink. |
| `Duration` | Total engine execution time, including reading, transformations, delays, flushing, publication, and reader cleanup. |
| `DiscardedReadEvents` | Number of successfully read events discarded by the engine before pipeline admission. |
| `DiscardedReadBytes` | Total payload size in bytes of events discarded by the engine before pipeline admission. |

Discarded read events are not included in `InputEvents`,
because they have not been admitted into the pipeline.

These events are distinct from events intentionally
dropped by transformers.

`DiscardedReadEvents` and `DiscardedReadBytes` are maintained
internally by the engine.

They are included in aggregated directional proxy statistics,
but are not currently exposed as separate fields in streaming
execution reports.

## Transformer metrics

| Metric | Description |
|---|---|
| `InputEvents` | Number of events passed to `Apply()`, including failed calls. |
| `OutputEvents` | Number of events successfully returned by `Apply()`, `Flush()`, and `FlushDue()`. |
| `AddedEvents` | Number of additional events created. |
| `RemovedEvents` | Number of intentionally dropped events. |
| `BufferedEvents` | Current number of internally buffered events. |
| `ReorderedEvents` | Number of events whose position changed within a window. |
| `DelayedEvents` | Number of successfully completed non-zero event delays. |
| `ApplyErrors` | Number of failed `Apply()` calls. |
| `FlushErrors` | Number of failed `Flush()` and `FlushDue()` calls. |
| `Conditional` | Whether this step has a `when` condition. |
| `MatchedEvents` | Events satisfying this step's condition, including matches followed by an `Apply()` error. |
| `SkippedEvents` | Events bypassing this step because its condition failed. |
| `Scheduled` | Whether this transformer has a configured fault schedule. |
| `ScheduleState` | Schedule state at the end of execution (`pending`, `active`, or `expired`). Empty when no schedule is configured. |
| `ScheduleAllowedEvents` | Number of events admitted by the schedule. |
| `ScheduleSkippedEvents` | Number of events bypassing the transformer because its schedule was pending or expired. |


## Streaming report

`Total duration` covers the full run from configuration loading through
resource cleanup. `Processing duration` measures time in the engine.
`Termination` uses the same [termination reasons](reports.md) as the JSON report.

If `max_duration` expires while connecting to a source or waiting for a sink,
the run succeeds with `Termination: max_duration` and `Processing duration: 0s`.
The total includes the time spent waiting.

```text
Scenario: combined-chaos
Seed: 42
Input: 100
Published: 110
Total duration: 6.253s
Processing duration: 6.241s
Termination: source_exhausted
[0] duplicate: input=100, output=120, added=20, removed=0, buffered=0, reordered=0, delayed=0, apply_errors=0, flush_errors=0, conditional=false, matched=0, skipped=0
[1] drop: input=30, output=20, added=0, removed=10, buffered=0, reordered=0, delayed=0, apply_errors=0, flush_errors=0, conditional=true, matched=30, skipped=90
[2] reorder: input=110, output=110, added=0, removed=0, buffered=0, reordered=84, delayed=0, apply_errors=0, flush_errors=0, conditional=false, matched=0, skipped=0
[3] sync-delay: input=110, output=110, added=0, removed=0, buffered=0, reordered=0, delayed=30, apply_errors=0, flush_errors=0, conditional=false, matched=0, skipped=0
```

## Metric consistency

For a scheduled transformer that processes events without errors:

```text
Stage arrivals = ScheduleAllowedEvents + ScheduleSkippedEvents
```

When both a schedule and a condition are configured:

```text
ScheduleAllowedEvents = MatchedEvents + SkippedEvents
InputEvents = MatchedEvents
```

When a schedule is configured without a condition:

```text
InputEvents = ScheduleAllowedEvents
```

These relationships apply independently to each pipeline stage.
Stage arrivals may differ from engine input events because
preceding transformers can duplicate, remove, or buffer events.

## Proxy Metrics

Proxy execution metrics are collected independently for
each direction.

Each direction includes standard engine and transformer
statistics, a directional seed, and aggregated discarded
read metrics.

| Metric | Description |
|---|---|
| `Seed` | Deterministic directional seed. |
| `DiscardedReadEvents` | Total number of read events discarded before pipeline admission. |
| `DiscardedReadBytes` | Total payload size in bytes of discarded read events. |

Directional discarded read metrics aggregate events
discarded at three levels:

- Transport reader, including queued messages discarded
  during cleanup and incoming messages discarded after
  the input limit is reached.
- Direction source, including messages read but discarded
  due to cancellation.
- Engine, including read results discarded before
  pipeline admission.

These metrics do not include events intentionally dropped
by transformers or events retained in transformer buffers.

Proxy-level statistics also include total execution duration,
session duration, session-started state, and structured
termination information.

Discarded reader queue events are distinct from intentionally
dropped events reported by transformers.

Normal peer closure triggers draining and final pipeline
flushing in the direction from the closing peer to the
remaining connected peer.

The reverse pipeline is canceled without flushing and
may retain buffered transformer events.

Final flushing remains subject to execution limits,
drain timeout, and transport availability.

Reaching the scenario input event limit initiates final
flushing of both active pipelines while their transports
remain available.

Consequently, streaming metric consistency equations should
only be applied when all input events have been processed,
all transformer buffers are empty, and all outputs have
been successfully published.

## Important considerations

- Transformer output does not guarantee successful downstream processing or publication.
- Buffered events are not considered dropped events.
- Discarded read events are not included in pipeline input counters.
- Partial statistics are preserved when execution fails or is canceled.
- Error counters reflect transformer method failures, not source or sink failures.
- Regular and time-based flush failures are counted together.
- When time-based flushing is disabled and execution is not interrupted by timing-dependent conditions, transformation metrics are reproducible for the same version, input sequence, configuration, and seed.
- When time-based flushing is enabled, reorder window boundaries may depend on event arrival and processing timing. Consequently, output ordering and transformation metrics may vary between executions.
- Execution duration and actual event delivery timing are not guaranteed to be deterministic.
