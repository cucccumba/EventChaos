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
        "flush_errors": 0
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

## Metrics

Execution reports include engine-level and per-transformer statistics.

Transformer indices are zero-based and correspond to their positions in the scenario.

See [Execution Metrics](metrics.md) for metric definitions.

Partial statistics may be available when execution fails.

## Duration

`duration_ms` represents the complete scenario execution lifecycle, including configuration loading, validation, component initialization, execution, and resource cleanup.

It does not include report serialization.

## Exit Codes

| Code | Description |
|---|---|
| `0` | Successful execution and report generation. |
| `1` | Execution or output error. |

A successful execution status indicates that EventChaos completed the scenario. It does not indicate that the target application passed a resilience test.

## Proxy Execution Reports

Proxy scenarios produce directional execution statistics instead
of a single streaming statistics object.

Proxy reports contain `"mode": "proxy"` and a `proxy_stats` object
when runtime statistics are available.

Existing streaming reports retain their original schema.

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
