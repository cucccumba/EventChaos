# Conditional Event Matching

EventChaos supports conditional transformations that target
specific events instead of affecting the entire event stream.

Conditions can match event payloads, event metadata, regular
expressions, JSONPath expressions, and composable logical
expressions.

## Quick Start

Add a `when` condition to a transformer to restrict which
events are affected.

```yaml
version: 1
name: conditional-duplicate
seed: 42

source:
  type: jsonl
  path: examples/events.jsonl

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

sink:
  type: stdout
```

Run the scenario:

```bash
eventchaos run examples/scenarios/conditional-duplicate.yaml
```

This scenario duplicates only `ORDER_CREATED` events.
All other events bypass the transformer and continue through
the pipeline unchanged.

## Event Matchers

Event matchers select which part of an event is evaluated
or combine several conditions into a logical expression.

| Type | Description |
|---|---|
| `payload` | Matches the event payload. |
| `key` | Matches the event key. |
| `id` | Matches the event identifier. |
| `header` | Matches the value of a named event header. |
| `and` | Matches when all nested conditions are satisfied. |
| `or` | Matches when at least one nested condition is satisfied. |
| `not` | Inverts the result of a nested condition. |

The `payload`, `key`, `id`, and `header` event matchers
delegate value matching to a nested payload matcher.

### Payload

Matches the raw event payload.

```yaml
when:
  type: payload
  matcher:
    type: contains
    expected: ORDER_CREATED
```

The payload matcher works directly with the event data,
not with a serialized representation of the entire event.

### Key

Matches the event key.

```yaml
when:
  type: key
  matcher:
    type: exact
    expected: orders
```

This condition matches events whose key is exactly `orders`.

The availability of event keys depends on the source
or transport adapter.

### ID

Matches the event identifier.

```yaml
when:
  type: id
  matcher:
    type: regex
    pattern: '^order-[0-9]+$'
```

This condition matches event identifiers such as `order-123`.

The event identifier is metadata provided by the source
or transport adapter. It is not automatically extracted
from the event payload.

### Header

Matches the value of a named event header.

```yaml
when:
  type: header
  name: eventchaos.websocket.message_type
  matcher:
    type: exact
    expected: binary
```

This condition matches binary WebSocket messages.

## Payload Matchers

Payload matchers evaluate the value selected by an event
matcher.

| Type | Parameters | Description |
|---|---|---|
| `exact` | `expected` | Exact byte comparison. |
| `contains` | `expected` | Byte substring matching. |
| `regex` | `pattern` | Go regular expression matching. |
| `json` | `match` | JSONPath-based value matching. |

### Exact

Matches the entire selected value byte for byte.

```yaml
when:
  type: payload
  matcher:
    type: exact
    expected: heartbeat
```

Examples:

| Payload | Matches |
|---|---|
| `heartbeat` | Yes |
| `HEARTBEAT` | No |
| `heartbeat-response` | No |
| ` heartbeat` | No |

For JSON payloads, exact matching compares raw bytes
rather than JSON structure. Use a JSON matcher when
formatting or field ordering may vary.

### Contains

Matches a non-empty byte sequence anywhere within
the selected value.

```yaml
when:
  type: payload
  matcher:
    type: contains
    expected: notification
```

Examples:

| Payload | Matches |
|---|---|
| `notification` | Yes |
| `new-notification` | Yes |
| `{"type":"notification"}` | Yes |
| `NOTIFICATION` | No |
| `ack` | No |

### Regex

Matches the selected value using Go regular expression
syntax.

```yaml
when:
  type: payload
  matcher:
    type: regex
    pattern: '^ORDER_[A-Z]+$'
```

Examples:

| Payload | Matches |
|---|---|
| `ORDER_CREATED` | Yes |
| `ORDER_CANCELLED` | Yes |
| `ORDER_123` | No |
| `CUSTOMER_CREATED` | No |

See [Go regular expression syntax](https://pkg.go.dev/regexp/syntax)
for supported expressions.

### JSONPath

Matches values selected from a JSON document using
JSONPath expressions.

```yaml
when:
  type: payload
  matcher:
    type: json
    match:
      - path: $.type
        expected: notification
```

Given the following payload:

```json
{
  "type": "notification",
  "priority": "high",
  "data": {
    "status": "active"
  }
}
```

The condition matches because the value selected by
`$.type` equals `notification`.

#### Nested Fields

```yaml
when:
  type: payload
  matcher:
    type: json
    match:
      - path: $.data.status
        expected: active
```

Legacy dotted field paths are also supported:

```yaml
path: data.status
```

#### Array Elements

```yaml
when:
  type: payload
  matcher:
    type: json
    match:
      - path: '$.items[0].status'
        expected: failed
```

This condition evaluates the status of the first
element in the `items` array.

#### Wildcard Selection

```yaml
when:
  type: payload
  matcher:
    type: json
    match:
      - path: '$.items[*].status'
        expected: failed
```

The condition matches if at least one selected
value equals `failed`.

#### Filter Expressions

JSONPath filters allow conditions to select specific
array elements.

```yaml
when:
  type: payload
  matcher:
    type: json
    match:
      - path: '$.items[?(@.type == "order")].status'
        expected: failed
```

This condition matches if at least one order item
has the status `failed`.

#### Multiple Conditions

A JSON matcher may contain multiple conditions.

```yaml
when:
  type: payload
  matcher:
    type: json
    match:
      - path: $.type
        expected: notification

      - path: $.priority
        expected: high
```

#### Expected Value Types

The `expected` parameter supports JSON-compatible values.

```yaml
match:
  - path: $.name
    expected: order

  - path: $.quantity
    expected: 10

  - path: $.active
    expected: true

  - path: $.error
    expected: null

  - path: $.tags
    expected:
      - order
      - important
```

JSON numbers compare by exact value. For example, `1`, `1.0`, and `1e0`
are equal, and `-0` equals `0`. Quoting a number in YAML makes it a string.
Use unquoted JSON decimal syntax to preserve large IDs and precise fractions.
Objects must have the same keys, and arrays must have the same elements
in the same order. These rules apply recursively.

## Logical Composition

Logical matchers allow multiple event matching conditions
to be combined into more complex expressions.

Logical matchers can be nested and can combine payload
conditions, metadata conditions, and other logical
matchers.

### AND

Matches when all nested conditions are satisfied.

```yaml
when:
  type: and
  matchers:
    - type: payload
      matcher:
        type: contains
        expected: notification

    - type: header
      name: eventchaos.websocket.message_type
      matcher:
        type: exact
        expected: text
```

This condition matches text WebSocket messages containing
the word `notification`.

### OR

Matches when at least one nested condition is satisfied.

```yaml
when:
  type: or
  matchers:
    - type: payload
      matcher:
        type: json
        match:
          - path: $.type
            expected: ORDER_CREATED

    - type: payload
      matcher:
        type: json
        match:
          - path: $.type
            expected: ORDER_CANCELLED
```

This condition matches either order creation or
order cancellation events.

### NOT

Inverts the result of a single nested condition.

```yaml
when:
  type: not
  matcher:
    type: payload
    matcher:
      type: exact
      expected: heartbeat
```

This condition matches every event except events whose
payload is exactly `heartbeat`.

### Nested Logical Conditions

The following example targets notification or update
events unless their priority is high.

```yaml
when:
  type: and
  matchers:
    - type: or
      matchers:
        - type: payload
          matcher:
            type: json
            match:
              - path: $.type
                expected: notification

        - type: payload
          matcher:
            type: json
            match:
              - path: $.type
                expected: update

    - type: not
      matcher:
        type: payload
        matcher:
          type: json
          match:
            - path: $.priority
              expected: high
```

| Event type | Priority | Matches |
|---|---|---|
| notification | low | Yes |
| notification | high | No |
| update | low | Yes |
| update | high | No |
| ack | low | No |
| heartbeat | low | No |

The maximum supported event matcher nesting depth is 32,
including the root matcher.

### Targeting Business Events

Application protocols frequently use the same WebSocket
connection for authentication, subscriptions,
acknowledgements, heartbeats, and business events.

Applying disruptions indiscriminately may interfere
with protocol initialization instead of testing the
intended business functionality.

Conditional matching allows disruptions to target
particular application messages.

```yaml
version: 1
name: selective-websocket-chaos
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
        when:
          type: payload
          matcher:
            type: json
            match:
              - path: $.type
                expected: notification
```

In this scenario, only notification messages are
eligible for duplication.

Authentication responses, subscription acknowledgements,
and other non-matching application messages bypass
the transformer.

The downstream-to-upstream direction remains unaffected.

EventChaos does not automatically recognize
application-specific message types. Conditions must
be configured according to the application protocol.

### Directional Conditions

Different conditions can be applied in each direction.

```yaml
downstream_to_upstream:
  transforms:
    - type: sync_delay
      probability: 0.5
      min_delay: 100ms
      max_delay: 500ms
      when:
        type: payload
        matcher:
          type: contains
          expected: request

upstream_to_downstream:
  transforms:
    - type: drop
      probability: 0.1
      when:
        type: payload
        matcher:
          type: json
          match:
            - path: $.type
              expected: notification
```

The client-to-server pipeline introduces delays for
matching requests.

The server-to-client pipeline drops a percentage of
matching notification messages.

### Text and Binary Messages

WebSocket message types can be selected using
the transport metadata header.

```yaml
when:
  type: header
  name: eventchaos.websocket.message_type
  matcher:
    type: exact
    expected: binary
```

This condition matches only binary WebSocket messages.

To match a specific JSON application message while
restricting the condition to text messages, combine
the header and payload matchers:

```yaml
when:
  type: and
  matchers:
    - type: header
      name: eventchaos.websocket.message_type
      matcher:
        type: exact
        expected: text

    - type: payload
      matcher:
        type: json
        match:
          - path: $.type
            expected: notification
```

WebSocket Ping, Pong, and Close frames are handled
at the transport level and do not enter transformation
pipelines.

Conditional matching operates on complete WebSocket
application messages, not individual frames or
network packets.

See [WebSocket Chaos Proxy](websocket-proxy.md) for
additional configuration options.

## Matching Metrics

See [Execution Metrics](metrics.md) and
[Execution Reports](reports.md).

## Current Limitations

- Conditional matching is configured through YAML scenarios.
- Conditions evaluate individual events and do not maintain
  cross-event matching state.
- EventChaos does not automatically identify
  application-specific control messages.
- Conditions are evaluated separately for each pipeline step.
- Conditional reordering may forward non-matching events
  ahead of previously buffered matching events.

## Examples

- [Conditional streaming scenario](../examples/scenarios/conditional-duplicate.yaml)
- [Conditional WebSocket proxy](../examples/scenarios/websocket/proxy-conditional.yaml)

## Related Documentation

- [Declarative Scenarios](scenarios.md)
- [Transformers](transformers.md)
- [WebSocket Integration](websocket.md)
- [WebSocket Chaos Proxy](websocket-proxy.md)
- [Execution Metrics](metrics.md)
- [Execution Reports](reports.md)
