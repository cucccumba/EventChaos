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
| `InputEvents` | Number of events passed to `Apply()`, including failed calls. |
| `OutputEvents` | Number of events successfully returned by `Apply()` and `Flush()`. |
| `AddedEvents` | Number of additional events created. |
| `RemovedEvents` | Number of intentionally dropped events. |
| `BufferedEvents` | Current number of internally buffered events. |
| `ReorderedEvents` | Number of events whose position changed within a window. |
| `DelayedEvents` | Number of successfully completed non-zero event delays. |
| `ApplyErrors` | Number of failed `Apply()` calls. |
| `FlushErrors` | Number of failed `Flush()` calls. |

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

## Important considerations

- Transformer output does not guarantee successful downstream processing or publication.
- Buffered events are not considered dropped events.
- Partial statistics are preserved when execution fails or is canceled.
- Error counters reflect transformer method failures, not source or sink failures.
- Event-count metrics are deterministic for successfully completed runs with the same version, input, configuration, and seed. Execution duration may vary.
