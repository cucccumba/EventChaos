# Transformers

Transformers are the core building blocks of EventChaos. They introduce controlled disruptions into event streams to simulate non-ideal event delivery conditions.

Each transformer receives an event and may return zero, one, or multiple events. Stateful transformers may also retain events internally and release them later.

## Available transformers

| Transformer | Behavior | Stateful |
|---|---|---|
| Duplicate | Creates additional copies of events | No |
| Drop | Removes events from the stream | No |
| Reorder | Shuffles events within bounded windows | Yes |
| Sync Delay | Introduces synchronous delivery delays | No |

## Conditional transforms

Add `when` to a transform to select which events reach its `Apply` method.
Omit `when` to process every event. An event that fails the condition passes
unchanged to the next step. Each step checks its own condition, including
for copies produced by earlier steps. A reorder window only buffers matching
events. Flushing the window does not evaluate its own condition again.

The [streaming example](../examples/scenarios/conditional-duplicate.yaml)
duplicates every order creation event.

## Duplicate

The Duplicate transformer probabilistically creates an additional copy of each input event.

### Behavior

- Each input event is independently selected for duplication.
- Selected events produce exactly two output events: the original event and its copy.
- Events retain their original IDs, keys, payloads, headers, and timestamps.
- Mutable event data is deep-copied.
- The transformer does not buffer events.

### Example

```text
Input:   A B C D E
Output:  A B B C D E E
```

In this example, events B and E were duplicated.

### Configuration

```dotenv
EVENTCHAOS_DUPLICATE_ENABLED=true
EVENTCHAOS_DUPLICATE_PROBABILITY=0.2
```

A probability of `1.0` duplicates every input event.

### Use cases

- Testing consumer idempotency.
- Simulating duplicate deliveries in at-least-once messaging systems.
- Validating deduplication mechanisms.
- Detecting repeated database writes or unintended side effects.

### Metrics

- `AddedEvents` — number of additional event copies created.

## Drop

The Drop transformer probabilistically removes events from the stream.

### Behavior

- Each input event is independently selected for removal.
- Selected events are not forwarded to downstream transformers.
- Other events are forwarded unchanged.
- The transformer does not buffer events.

### Example

```text
Input:   A B C D E
Output:  A C E
```

In this example, events B and D were dropped.

### Configuration

```dotenv
EVENTCHAOS_DROP_ENABLED=true
EVENTCHAOS_DROP_PROBABILITY=0.2
```

A probability of `1.0` removes every input event.

### Use cases

- Simulating event loss.
- Testing application behavior when expected events are missing.
- Validating reconciliation and recovery mechanisms.
- Detecting dependencies on complete event sequences.
- Testing timeout and fallback logic.

### Metrics

- `RemovedEvents` — number of intentionally dropped events.

## Reorder

The Reorder transformer changes the delivery order of events by collecting them into bounded windows and shuffling each window independently.

### Behavior

1. Incoming events are accumulated in an internal buffer.
2. Once the configured window size is reached, the buffered events are shuffled using a seeded random number generator.
3. The shuffled events are forwarded to downstream transformers.
4. The buffer is cleared, and the next window is collected.

Events are neither duplicated nor removed by this transformer.

### Example

With a window size of 3:

```text
Input:    A B C | D E F | G H

Windows: [A B C] [D E F] [G H]

Output:   C A B | E D F | H G
```

The final incomplete window is shuffled and released when the input stream reaches its end.

The output order shown above is illustrative. The actual permutation depends on the configured seed.

### Configuration

```dotenv
EVENTCHAOS_REORDER_ENABLED=true
EVENTCHAOS_REORDER_WINDOW=3
```

The window size must be at least 2.

Larger windows allow events to be reordered across greater distances but require more buffering.


### Use cases

- Testing out-of-order event delivery.
- Validating event versioning and sequence tracking.
- Testing eventual consistency.
- Detecting dependencies on arrival order.
- Validating handling of stale updates.
- Testing event-driven state machines.

### Buffering and flushing

An incomplete reorder window is shuffled and released when:

- The configured window size is reached.
- The configured `flush_timeout` expires.
- The pipeline performs a final flush.

The flush timeout starts when the first event enters an empty buffer. Subsequent events do not extend the deadline. After flushing, the next event starts a new timeout.

A timeout of `0s` disables time-based flushing and preserves the original window-based behavior.

The timeout controls when buffered events become eligible for flushing. It does not guarantee a strict delivery latency.

When time-based flushing is enabled, window boundaries may depend on event arrival timing. Identical seeds and input sequences alone do not guarantee identical output ordering.

### Limitations

- Events are shuffled only within their respective windows.
- Events cannot move between separate windows.
- A random shuffle may preserve the original order.
- An incomplete window may remain buffered until the input stream ends.
- Memory consumption depends on the window size and the size of buffered events.

### Metrics

- `BufferedEvents` — current number of events retained in the internal buffer.
- `ReorderedEvents` — number of events whose final position differs from their original position within a shuffled window.

An event that participates in a shuffle but remains in its original position is not counted as reordered.

## Sync Delay

The Sync Delay transformer introduces configurable synchronous delays before forwarding events.

### Behavior

- Each input event is independently selected for delay.
- A delay duration is generated within the configured range.
- The transformer waits until the delay completes before forwarding the event.
- Events not selected for delay are forwarded immediately.
- Event content and relative input order are preserved.
- Waiting is interruptible through context cancellation.

### Example

```text
Event   Delay    Forwarded at
A       200ms    200ms
B         0ms    200ms
C       300ms    500ms
D       100ms    600ms
```

The example assumes sequential processing and excludes other execution overhead.

### Configuration

```dotenv
EVENTCHAOS_SYNC_DELAY_ENABLED=true
EVENTCHAOS_SYNC_DELAY_PROBABILITY=0.5
EVENTCHAOS_SYNC_DELAY_MIN=100ms
EVENTCHAOS_SYNC_DELAY_MAX=500ms
```

Random delay durations are generated within the half-open interval `[min, max)`.

To configure a fixed delay, set the minimum and maximum durations to the same value:

```dotenv
EVENTCHAOS_SYNC_DELAY_PROBABILITY=1.0
EVENTCHAOS_SYNC_DELAY_MIN=500ms
EVENTCHAOS_SYNC_DELAY_MAX=500ms
```

### Use cases

- Simulating slow event delivery.
- Testing timeout behavior.
- Validating application behavior under delayed updates.
- Simulating reduced event throughput.
- Testing latency-sensitive workflows.
- Validating recovery from slow upstream event delivery.

### Synchronous execution

Sync Delay blocks the processing pipeline while waiting.

Unlike asynchronous delays, subsequent events cannot overtake a delayed event.

Consequently, Sync Delay reduces the overall throughput of the scenario.

The expected additional execution time can be estimated as:

```text
Additional time = N × P × (MinDelay + MaxDelay) / 2
```

Where:

- `N` is the number of events received by the transformer.
- `P` is the configured delay probability.
- `MinDelay` and `MaxDelay` define the delay range.

For example, processing 10,000 events with a probability of `0.2` and a delay range of `100ms` to `500ms` introduces approximately 10 minutes of additional execution time on average.

### Limitations

- Delays block subsequent event processing.
- Events cannot overtake each other.
- Actual waiting times may vary due to operating system scheduling.
- The transformer does not simulate independent asynchronous delivery latency.

Asynchronous event delays are planned for future releases.

### Metrics

- `DelayedEvents` — number of events for which a non-zero delay completed successfully.

Events with zero-duration delays or interrupted delays are not counted as successfully delayed events.

## Combining transformers

Transformers can be combined to simulate multiple delivery disruptions within a single scenario.

The current CLI executes enabled transformers in the following fixed order:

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

Each transformer operates on the output of the preceding transformer rather than directly on the original input stream.

For example:

```text
Input:       A B C D E
Duplicate:   A B B C D E
Drop:        A B C E
Reorder:     C A E B
Sync Delay:  C A E B
Output:      C A E B
```

This example assumes a reorder window size of 4. The exact sequence depends on the configured probabilities and seed.

The order of transformations affects the resulting behavior. A duplicated event may subsequently be dropped, reordered, or delayed independently of its original event.

Custom transformer ordering is planned as part of declarative scenario configuration.

## Deterministic execution

All randomized transformers use seeded pseudo-random number generators.

Each transformer receives an independently derived seed based on the scenario seed.

Given the same EventChaos version, input event sequence, configuration, and seed, a successfully completed scenario produces reproducible transformation decisions and output event ordering.

This includes:

- Duplication decisions.
- Dropping decisions.
- Window permutations.
- Selected delay durations.

Determinism does not guarantee identical wall-clock execution times. Actual event delivery timing may vary due to operating system scheduling and external conditions.

## Summary

| Transformer | Changes event count | Changes order | Introduces waiting |
|---|---|---|---|
| Duplicate | Increases | No | No |
| Drop | Decreases | No | No |
| Reorder | No | Yes | Buffers events |
| Sync Delay | No | No | Yes |
