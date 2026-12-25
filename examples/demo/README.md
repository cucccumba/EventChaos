# EventChaos — WebSocket Chaos Demo

This demo shows how EventChaos injects message-level faults into live WebSocket communication without changing the client or server code.

Run the same event stream twice: first with a direct connection, then through the EventChaos bidirectional proxy. Compare the messages received by the client and inspect the proxy execution report.

## Architecture

```mermaid
flowchart LR
    P[HTTP Publisher] -->|POST /publish| S[WebSocket Server]
    C[WebSocket Client] -->|Subscription| E[EventChaos Proxy]
    E -->|Delayed requests| S
    S -->|Events| E
    E -->|Transformed messages| C
```

- `server.py` — local TLS-enabled WebSocket server with bearer authentication, topic subscriptions and an HTTP publishing API.
- `client.py` — terminal client that detects duplicate, missing and out-of-order sequence numbers.
- `proxy.yaml` — EventChaos scenario with independent directional transformations (delay, duplicate, drop and reorder).
- `requirements.txt` — Python dependencies.
- `publish_events.ps1` — publishes ten sample events at 300 ms intervals using PowerShell.

## Prerequisites

- Python 3.10 or later.
- EventChaos v0.1.0-alpha.3 or later, available on [GitHub Releases](https://github.com/cucccumba/EventChaos/releases).
- Three terminals for the baseline test; four for the proxy test.

Download or clone the repository and enter the demo directory:

```bash
git clone https://github.com/cucccumba/EventChaos.git
cd EventChaos/examples/demo
```

Run all commands from `examples/demo`. The commands assume `eventchaos` is available in `PATH`. If using a local binary, substitute `./eventchaos` on Linux/macOS or `.\eventchaos.exe` on Windows.

## 1. Install dependencies

Ensure `requirements.txt` contains:

```text
websocket-server==0.6.4
cryptography>=42
websocket-client>=1.8,<2
```

Windows (PowerShell):

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Linux/macOS:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

Activate the virtual environment in each terminal running Python:

Windows (PowerShell):

```powershell
.\.venv\Scripts\Activate.ps1
```

Linux/macOS:

```bash
source .venv/bin/activate
```

Alternatively, replace `python` in the commands below with `.\.venv\Scripts\python.exe` on Windows or `.venv/bin/python` on Linux/macOS.

## 2. Start the WebSocket server

Terminal 1:

```bash
python server.py
```

On first launch, the server generates a local self-signed certificate (`localhost.pem`) and private key (`localhost-key.pem`). Both files must be present on subsequent launches, or both absent to regenerate them.

| Service | Endpoint |
|---|---|
| WebSocket | `wss://127.0.0.1:8443/kafkacomet/socket/websocket` |
| HTTP publishing API | `http://127.0.0.1:8081/publish` |
| Demo topic | `demo.events` |

The server uses the local demo token `TOKEN_PLACEHOLDER`. Both listeners bind to loopback only. No external services or message brokers are required.

## 3. Baseline: direct connection

Terminal 2:

```bash
python client.py --expected-events 10
```

Wait until the client prints `READY topic=demo.events` and the server logs the subscription. The client verifies the server certificate using `localhost.pem`.

### Publish ten events

Terminal 3, Windows (PowerShell):

```powershell
.\publish_events.ps1
```

If PowerShell blocks the script, review its contents first. You can permit execution for the current terminal only:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\publish_events.ps1
```

Linux/macOS:

```bash
for i in $(seq 1 10); do
  curl -fsS -X POST http://127.0.0.1:8081/publish \
    -H 'Content-Type: application/json' \
    -d "{\"topic\":\"demo.events\",\"body\":{\"id\":$i,\"type\":\"order.created\"}}"
  printf '\n'
  sleep 0.3
done
```

The server should log `delivered=1` for each published event. The PowerShell script suppresses HTTP response output. The server assigns sequence numbers per connection, starting at 1.

Wait for the client to finish after its idle timeout (30 seconds by default). Expected baseline summary, assuming all ten events are delivered:

```text
TRANSPORT SUMMARY
messages_received: 11
subscription_acks: 1
relay_messages: 10
other_messages: 0
invalid_messages: 0

APPLICATION SUMMARY
received: 10
unique: 10
duplicates: 0
out_of_order: 0
unseen_within_range: 0
expected_events: 10
missing_events: 0
missing_sequences: []
unexpected_sequences: []
delivery_completeness: 100.0%
```

Restart the server before the next experiment to ensure a fresh event sequence. Keep the generated certificate files.

## 4. Chaos: connect through EventChaos

Use the supplied `proxy.yaml` without modifications:

```yaml
version: 1
name: websocket-chaos-demo
seed: 42

proxy:
  type: websocket

  upstream:
    url: wss://127.0.0.1:8443/kafkacomet/socket/websocket
    forward_headers:
      - Authorization
    tls:
      ca_file: localhost.pem

  downstream:
    listen_address: "127.0.0.1:9090"
    path: /events

  downstream_to_upstream:
    transforms:
      - type: sync_delay
        probability: 1.0
        min_delay: 500ms
        max_delay: 500ms

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.5

      - type: drop
        probability: 0.1

      - type: reorder
        window: 3
```

The client-to-server pipeline delays every application message by 500 ms. The server-to-client pipeline duplicates messages with probability 0.5, drops messages with probability 0.1, and reorders messages in windows of three. The drop probability applies to the output of Duplicate, not directly to the original event stream.

Terminal 4 (from `examples/demo`, so `localhost.pem` resolves correctly):

```bash
eventchaos validate proxy.yaml
eventchaos run proxy.yaml --report report.json
```

Terminal 2:

```bash
python client.py --url ws://127.0.0.1:9090/events --idle-timeout 90 --expected-events 10
```

**Wait for the server to log the successful subscription, not for the client's `READY` message.** The proxy transforms subscription acknowledgements as well as relay messages. Reorder may hold an acknowledgement until more messages arrive. Waiting for client readiness before publishing can therefore stall this experiment.

Terminal 3 (PowerShell):

```powershell
.\publish_events.ps1
```

On Linux/macOS, repeat the publishing loop from step 3. Publish exactly ten events, then let the client finish after its idle timeout. Wait for EventChaos to terminate and write `report.json`.

## 5. Observed experiment results

The following results were observed with EventChaos v0.1.0-alpha.3, seed 42, the supplied scenario, and ten published events. Two proxy runs produced the same transformation counters and application-level counts. The baseline column below is the expected direct-connection result, not a measured baseline from those runs.

### Client output

Actual client log, with timestamps and event bodies omitted for readability:

```text
[OK] seq=1
subscribe: {'topic': 'demo.events', 'success': True}
READY topic=demo.events
subscribe: {'topic': 'demo.events', 'success': True}
[DUPLICATE] seq=1
[GAP (possibly delayed)] seq=3
[OUT OF ORDER] seq=2
[GAP (possibly delayed)] seq=5
[DUPLICATE] seq=5
[OUT OF ORDER] seq=4
[OK] seq=6
[OK] seq=7
[OK] seq=8
Idle timeout; ending demo.

TRANSPORT SUMMARY
messages_received: 12
subscription_acks: 2
relay_messages: 10
other_messages: 0
invalid_messages: 0

APPLICATION SUMMARY
received: 10
unique: 8
duplicates: 2
out_of_order: 2
unseen_within_range: 0
expected_events: 10
missing_events: 2
missing_sequences: [9, 10]
unexpected_sequences: []
delivery_completeness: 80.0%
```

### Direct connection vs. chaos proxy

| Metric | Direct (expected) | Proxy (observed) |
|---|---:|---:|
| Published business events | 10 | 10 |
| Received application messages (including ACKs) | 11 | 12 |
| Subscription acknowledgements | 1 | 2 |
| Received relay messages | 10 | 10 |
| Unique business events | 10 | 8 |
| Duplicate business events | 0 | 2 |
| Out-of-order business events | 0 | 2 |
| Missing business events | 0 | 2 |
| Delivery completeness | 100% | 80% |

Although the client received ten relay messages, only eight were unique. The observed sequence was:

```text
Input:   1 2 3 4 5 6 7 8 9 10
Output:  1 1 3 2 5 5 4 6 7 8
```

The first relay message arrived before both subscription acknowledgements, demonstrating that message-level chaos can affect application protocol ordering as well as business events.

### EventChaos execution report

Observed counters (timing fields omitted):

```text
Scenario: websocket-chaos-demo
Mode: proxy
Seed: 42
Input: 12
Published: 13
Session started: true

Downstream -> Upstream:
Seed: 6587506558949300013
Input: 1
Published: 1
Discarded read events: 0
Discarded read bytes: 0
[0] sync-delay: input=1, output=1, added=0, removed=0, buffered=0, reordered=0, delayed=1, apply_errors=0, flush_errors=0

Upstream -> Downstream:
Seed: -8058933681784876449
Input: 11
Published: 12
Discarded read events: 0
Discarded read bytes: 0
[0] duplicate: input=11, output=14, added=3, removed=0, buffered=0, reordered=0, delayed=0, apply_errors=0, flush_errors=0
[1] drop: input=14, output=13, added=0, removed=1, buffered=0, reordered=0, delayed=0, apply_errors=0, flush_errors=0
[2] reorder: input=13, output=12, added=0, removed=0, buffered=1, reordered=8, delayed=0, apply_errors=0, flush_errors=0

Termination:
Phase: session
Reason: normal_close
Direction: downstream_to_upstream
Endpoint: downstream
Operation: read
Close code: 1000
Error: failed to close WebSocket: failed to read frame header: EOF
```

### Reconcile proxy and client metrics

| Stage | Input | Output | Effect |
|---|---:|---:|---|
| Sync Delay (client to server) | 1 | 1 | One delayed subscription request |
| Duplicate (server to client) | 11 | 14 | Three additional messages |
| Drop | 14 | 13 | One removed message |
| Reorder | 13 | 12 | One message remains buffered; eight reordered according to transformer metrics |
| Client | 12 | — | Two ACKs and ten relay messages received |

The server-to-client message balance is `11 + 3 - 1 - 1 = 12`. EventChaos published 12 messages in this direction and the client received all 12. The total proxy count of 13 also includes the single client-to-server subscription request.

The proxy counts every application WebSocket message, while business-event statistics count only relay messages. Therefore `duplicate.added=3` and `duplicates=2` are consistent with the extra subscription acknowledgement. Likewise, the Reorder transformer's `reordered=8` is not the same metric as the client's `out_of_order=2`, which counts newly observed sequence numbers below the highest previously observed sequence.

The client did not receive sequences 9 and 10 before termination. The aggregate report alone does not identify which message was dropped or which remained buffered. `unseen_within_range=0` refers only to the observed range 1–8; `--expected-events 10` also detects missing trailing events.

## 6. Repeat or vary the experiment

Restart the server, proxy and client, keep seed 42 and publish the same ten events in the same order. Compare directional counters and the received sequence. Two observed runs had identical transformation counters. Deterministic transformation decisions require identical input sequences, configuration and EventChaos version; network timing and session termination timing may vary.

Try changing the seed, probabilities or transformer order one at a time. For a simpler experiment, replace the server-to-client pipeline with a single Duplicate transformer at probability 1.0. Keep in mind that Drop and Reorder also affect subscription acknowledgements and that alpha.3 does not flush incomplete reorder windows on session termination.

## Client options

```bash
python client.py --help
```

| Option | Default |
|---|---|
| `--url` | `wss://127.0.0.1:8443/kafkacomet/socket/websocket` |
| `--topic` | `demo.events` |
| `--token` | `TOKEN_PLACEHOLDER` |
| `--ca` | `localhost.pem` next to the client script |
| `--idle-timeout` | `30` seconds |
| `--expected-events` | Unset; set to `10` for this demo (expected sequence range 1–10) |

The server accepts `--port`, `--api-port` (0 disables the publisher), and `--no-pong` for direct client timeout experiments. WebSocket Ping/Pong control frames are handled independently on each side of EventChaos; `--no-pong` is not a transparent end-to-end Ping/Pong experiment through the proxy.

## Troubleshooting

- **HTTP 401:** check the demo bearer token and the proxy's `Authorization` header allowlist.
- **TLS verification error:** check that `localhost.pem` matches the running server certificate and that EventChaos is launched from the demo directory.
- **`delivered: 0`:** wait for the server to log a subscription to the published topic.
- **Normal close with EOF diagnostic:** if the report shows `normal_close`, close code `1000`, and the process exits successfully, an EOF during the closing handshake does not by itself mean the experiment failed. Check the delivery counts and termination status.
- **Proxy exited:** alpha.3 supports one downstream session per execution. Restart it before connecting again.
- **Connection timeout:** start the server first and connect the client promptly after launching the proxy.

## Further reading

- [WebSocket Chaos Proxy](../../docs/websocket-proxy.md)
- [Declarative Scenarios](../../docs/scenarios.md)
- [Execution Reports](../../docs/reports.md)
- [EventChaos Releases](https://github.com/cucccumba/EventChaos/releases)
