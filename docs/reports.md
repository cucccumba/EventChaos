# Execution Reports

EventChaos provides human-readable diagnostics and optional machine-readable JSON execution reports.

## Usage

```bash
eventchaos run scenario.yaml --report report.json
```

Transformed events are written to standard output. Human-readable diagnostics are written to standard error.

The JSON report is written to the specified file.

Existing report files are not overwritten.

## Report Format

```json
{
  "version": 1,
  "scenario": "duplicate-delivery",
  "seed": 42,
  "status": "success",
  "termination_reason": "source_exhausted",
  "started_at": "2026-12-11T12:00:00Z",
  "finished_at": "2026-12-11T12:00:00Z",
  "duration_ms": 0,
  "stats": {
    "input_events": 5,
    "published_events": 10,
    "transformers": [
      {
        "index": 0,
        "name": "duplicate",
        "input_events": 5,
        "output_events": 10,
        "added_events": 5,
        "removed_events": 0,
        "buffered_events": 0,
        "reordered_events": 0,
        "delayed_events": 0,
        "apply_errors": 0,
        "flush_errors": 0,
        "conditional": false,
        "matched_events": 0,
        "skipped_events": 0,
        "scheduled": false,
        "schedule_state": "",
        "schedule_allowed_events": 0,
        "schedule_skipped_events": 0
      }
    ]
  }
}
```

The report schema is versioned independently of the application and scenario schemas.

## Execution Status

| Status | Description |
|---|---|
| `success` | Scenario execution completed successfully. |
| `failed` | Scenario execution failed. |
| `canceled` | Execution was canceled. |
| `timeout` | The execution context deadline was exceeded. |

Failed executions include a machine-readable error code:

```json
"error": {
  "code": "execution_failed"
}
```

Supported error codes:

- `execution_failed`
- `context_canceled`
- `deadline_exceeded`

Raw error messages are not included in JSON reports.

Scenario metadata may be omitted if execution fails before the scenario is validated.

## Termination Reasons

The top-level `termination_reason` field describes why
scenario execution ended.

| Status | Termination reason | Description |
|---|---|---|
| `success` | `source_exhausted` | The streaming source reached the end of its input. |
| `success` | `peer_closed` | A proxy peer closed the connection normally. |
| `success` | `max_duration` | The scenario duration limit was reached. |
| `success` | `max_input_events` | The input event limit was reached. |
| `success` | `max_published_events` | The publication limit was reached. |
| `canceled` | `canceled` | Execution was canceled by the caller. |
| `timeout` | `timeout` | An external deadline or transport timeout was reached. |
| `failed` | `error` | An execution error occurred. |

Successful completion caused by an execution limit does not
produce an execution error.

The scenario duration limit is distinct from transport
timeouts. Reaching `max_duration` produces a successful
execution status, whereas a transport timeout produces
a timeout status.

Proxy reports retain the detailed `proxy_stats.termination`
object alongside the unified top-level termination reason.

The new field is an additive change to report schema version 1.

### CI/CD Assertions

Verify that a bounded experiment reached its publication limit:

```bash
jq -e '.status == "success" and
       .termination_reason == "max_published_events"' report.json
```

Verify the total number of published events across both
proxy directions:

```bash
jq -e '(
  .proxy_stats.downstream_to_upstream.published_events +
  .proxy_stats.upstream_to_downstream.published_events
) <= 1500' report.json
```

Verify that a scheduled duplication window expired and
produced at least one additional event:

```bash
jq -e '
  .status == "success" and
  (.stats.transformers[0] |
    .scheduled == true and
    .schedule_state == "expired" and
    .added_events > 0
  )
' report.json
```

This assertion can detect scenarios that complete successfully
without reaching the intended fault injection window.

## Metrics

Execution reports include engine-level and per-transformer statistics.

Transformer indices are zero-based and correspond to their positions in the scenario.

Each transformer includes conditional matching metrics: `conditional`, `matched_events`, `skipped_events`
and schedule metrics: `scheduled`, `schedule_state`, `schedule_allowed_events`, `schedule_skipped_events`
in streaming reports and in both proxy directions. See
[transformer metrics](metrics.md#transformer-metrics) for counting rules.

See [Execution Metrics](metrics.md) for metric definitions.

Partial statistics may be available when execution fails.

## Duration

`duration_ms` represents the complete scenario execution lifecycle, including configuration loading, validation, component initialization, execution, and resource cleanup.

The streaming CLI displays the same interval as `Total duration` and reports
engine time separately as `Processing duration`. Both exclude report serialization.

## Exit Codes

| Code | Description |
|---|---|
| `0` | Successful execution and report generation. |
| `1` | Execution or output error. |

A successful execution status indicates that EventChaos completed the scenario. It does not indicate that the target application passed a resilience test.

Reaching a configured execution limit returns exit code `0` provided that resource cleanup and report generation succeed.

## Proxy Execution Reports

Proxy scenarios produce directional execution statistics instead
of a single streaming statistics object.

Proxy reports contain `"mode": "proxy"` and a `proxy_stats` object
when runtime statistics are available.

Each direction contains its own seed, duration, input event count,
published event count, transformer metrics, and discarded read
queue statistics.

The termination object describes the phase, reason, direction,
endpoint, operation, and WebSocket close code when available.

Raw termination errors and close reason text are not serialized.

If initialization fails before the proxy starts, `proxy_stats`
may be absent even when the execution mode is known.

Example CI assertions:

```bash
jq -e '.mode == "proxy" and .status == "success"' report.json
```

```bash
jq '.proxy_stats.upstream_to_downstream.published_events' report.json
```

```bash
jq '.proxy_stats.termination.reason' report.json
```

## CI/CD Integration

```yaml
- name: Run chaos scenario
  run: |
    eventchaos run scenarios/duplicate.yaml \
      --report report.json > output.jsonl

- name: Upload execution report
  if: always()
  uses: actions/upload-artifact@v4
  with:
    name: chaos-report
    path: report.json
```

Reports can be processed using standard JSON tools:

```bash
jq -e '.status == "success"' report.json
```

```bash
jq '.stats.published_events' report.json
```
