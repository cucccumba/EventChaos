# Execution Metrics

EventChaos collects engine-level and per-transformer statistics. Execution reports are written to `stderr`, keeping the event stream on `stdout` separate.

## Engine metrics

| Metric | Description |
|---|---|
| `InputEvents` | Number of events successfully read from the source. |
| `PublishedEvents` | Number of events successfully published to the sink. |
| `Duration` | Total engine execution time, including transformations, delays, flushing, and publication. |

## Transformer metrics

| Metric | Description |
|---|---|
| `InputEvents` | Number of events admitted into the pipeline. |
| `OutputEvents` | Number of events successfully returned by Apply(), Flush(), and FlushDue(). |
| `AddedEvents` | Number of additional events created. |
| `RemovedEvents` | Number of intentionally dropped events. |
| `BufferedEvents` | Current number of internally buffered events. |
| `ReorderedEvents` | Number of events whose position changed within a window. |
| `DelayedEvents` | Number of successfully completed non-zero event delays. |
| `ApplyErrors` | Number of failed `Apply()` calls. |
| `FlushErrors` | Number of failed regular or timed flush operations. |
| `DiscardedReadEvents` | Number of read events discarded before pipeline admission. |
| `DiscardedReadBytes` | Total payload size of discarded read events. |

All operation metrics are cumulative counters except `BufferedEvents`, which represents the current buffer size.

## Example report

```text
Scenario: combined-chaos
Seed: 42
Input: 100
Published: 110
Duration: 6.241s
duplicate: input=100, output=120, added=20, removed=0, buffered=0, reordered=0, delayed=0, apply_errors=0, flush_errors=0
drop: input=120, output=110, added=0, removed=10, buffered=0, reordered=0, delayed=0, apply_errors=0, flush_errors=0
reorder: input=110, output=110, added=0, removed=0, buffered=0, reordered=84, delayed=0, apply_errors=0, flush_errors=0
sync-delay: input=110, output=110, added=0, removed=0, buffered=0, reordered=0, delayed=30, apply_errors=0, flush_errors=0
```

The values above are illustrative.

## Metric consistency

For a transformer starting with an empty buffer and operating without errors:

```text
Output = Input + Added - Removed - Buffered
```

For a successfully completed scenario:

```text
Published = Input + TotalAdded - TotalRemoved
```

## Proxy Metrics

Proxy execution metrics are collected independently for
each direction.

Each direction includes standard engine and transformer
statistics and additional reader queue metrics.

| Metric | Description |
|---|---|
| `Seed` | Deterministic directional seed. |
| `DiscardedReadEvents` | Queued application messages discarded during cleanup. |
| `DiscardedReadBytes` | Payload bytes discarded from the reader queue. |

Proxy-level statistics also include total execution duration,
session duration, session-started state, and structured
termination information.

Discarded reader queue events are distinct from intentionally
dropped events reported by transformers.

A normally completed proxy session may still contain buffered
transformer events. Incomplete reorder windows are not
automatically flushed during proxy shutdown.

Consequently, streaming metric consistency equations should
only be applied when all input events have been processed,
all transformer buffers are empty, and all outputs have
been successfully published.

## Important considerations

- Transformer output does not guarantee successful downstream processing or publication.
- Buffered events are not considered dropped events.
- Partial statistics are preserved when execution fails or is canceled.
- Error counters reflect transformer method failures, not source or sink failures.
- Event-count metrics are deterministic for successfully completed runs with the same version, input, configuration, and seed. Execution duration may vary.
