"""Terminal demo client for the local WebSocket event server."""
import argparse
import json
import ssl
import time
from dataclasses import dataclass, field
from pathlib import Path

import websocket


@dataclass
class Metrics:
    messages: int = 0
    subscription_acks: int = 0
    relay_messages: int = 0
    other_messages: int = 0
    invalid_messages: int = 0
    received: int = 0
    duplicates: int = 0
    reordered: int = 0
    highest: int = 0
    seen: set[int] = field(default_factory=set)

    def observe(self, raw):
        self.messages += 1
        try:
            frame = json.loads(raw)['v2']
            operation = frame['operation']
            if operation == 'relay':
                message = frame['message']
                seq = message['sequence']
                body = message['body']
                if type(seq) is not int or seq < 1:
                    raise ValueError('invalid sequence')
            elif operation == 'subscribe':
                response = frame['response']
                if not isinstance(response, dict):
                    raise ValueError('invalid subscription response')
        except (ValueError, KeyError, TypeError, UnicodeError):
            self.invalid_messages += 1
            return f'[INVALID] {raw!r}'
        if operation == 'subscribe':
            self.subscription_acks += 1
            return f'subscribe: {response}'
        if operation != 'relay':
            self.other_messages += 1
            return f'{operation}: {frame.get("response")}'
        self.relay_messages += 1
        self.received += 1
        if seq in self.seen:
            self.duplicates += 1
            status = 'DUPLICATE'
        else:
            if seq < self.highest:
                self.reordered += 1
                status = 'OUT OF ORDER'
            elif seq > self.highest + 1:
                status = 'GAP (possibly delayed)'
            else:
                status = 'OK'
            self.seen.add(seq)
            self.highest = max(self.highest, seq)
        return f'[{status}] seq={seq} body={json.dumps(body, ensure_ascii=False)}'

    def summary(self, expected=None):
        print('\nTRANSPORT SUMMARY')
        for name in ('messages', 'subscription_acks', 'relay_messages', 'other_messages', 'invalid_messages'):
            label = 'messages_received' if name == 'messages' else name
            print(f'{label}: {getattr(self, name)}')
        print('\nAPPLICATION SUMMARY')
        print(f'received: {self.received}')
        print(f'unique: {len(self.seen)}')
        print(f'duplicates: {self.duplicates}')
        print(f'out_of_order: {self.reordered}')
        print(f'unseen_within_range: {self.highest - len(self.seen)}')
        if expected is not None:
            missing = [n for n in range(1, expected + 1) if n not in self.seen]
            unexpected = sorted(n for n in self.seen if n > expected)
            print(f'expected_events: {expected}')
            print(f'missing_events: {len(missing)}')
            print(f'missing_sequences: {missing}')
            print(f'unexpected_sequences: {unexpected}')
            print(f'delivery_completeness: {(expected - len(missing)) / expected:.1%}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='wss://127.0.0.1:8443/kafkacomet/socket/websocket')
    parser.add_argument('--topic', default='demo.events')
    parser.add_argument('--token', default='TOKEN_PLACEHOLDER')
    parser.add_argument('--ca', default=str(Path(__file__).with_name('localhost.pem')))
    parser.add_argument('--idle-timeout', type=float, default=30)
    parser.add_argument('--expected-events', type=int, help='Expected sequence range 1..N (use a fresh server for each run)')
    args = parser.parse_args()
    if args.idle_timeout <= 0:
        parser.error('--idle-timeout must be positive')
    if args.expected_events is not None and args.expected_events <= 0:
        parser.error('--expected-events must be positive')
    tls = {'ca_certs': args.ca, 'cert_reqs': ssl.CERT_REQUIRED} if args.url.startswith('wss://') else {}
    metrics = Metrics()
    conn = None
    ready = False
    try:
        conn = websocket.create_connection(args.url, header=[f'Authorization: Bearer {args.token}'], sslopt=tls, timeout=args.idle_timeout)
        print(f'CONNECTED {args.url}', flush=True)
        started = time.monotonic()
        conn.send(json.dumps({'v2': {'ref': 'demo-1', 'operation': 'subscribe', 'consumerId': 'demo-client', 'topics': [{'name': args.topic}]}}))
        while True:
            # Count application data frames, not WebSocket control frames.
            opcode, raw = conn.recv_data()
            if opcode == websocket.ABNF.OPCODE_CLOSE:
                print('Peer closed connection.')
                break
            if opcode not in (websocket.ABNF.OPCODE_TEXT, websocket.ABNF.OPCODE_BINARY):
                continue
            elapsed = time.monotonic() - started
            print(f'+{elapsed:7.3f}s {metrics.observe(raw)}', flush=True)
            if not ready:
                try:
                    frame = json.loads(raw)['v2']
                    if frame.get('operation') == 'subscribe' and frame.get('response', {}).get('success'):
                        ready = True
                        print(f'READY topic={args.topic}', flush=True)
                except (ValueError, KeyError, TypeError, AttributeError):
                    pass
    except websocket.WebSocketTimeoutException:
        print('Idle timeout; ending demo.')
    except KeyboardInterrupt:
        print('\nStopped.')
    finally:
        try:
            if conn is not None:
                conn.close()
        finally:
            metrics.summary(args.expected_events)


if __name__ == '__main__':
    main()
