"""Local kafkacomet V2 emulator for the Ciena discovery client."""
import argparse
from datetime import datetime, timedelta, timezone
from http.client import parse_headers
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import logging
from pathlib import Path
import ssl
from threading import Lock, Thread

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from websocket_server import WebSocketHandler, WebsocketServer

PATH = "/kafkacomet/socket/websocket"
API_PATH = "/publish"
TOKEN = "TOKEN_PLACEHOLDER"
BASE = Path(__file__).resolve().parent
MAX_BODY = 1 << 20


def tls_context():
    cert_path, key_path = BASE / "localhost.pem", BASE / "localhost-key.pem"
    if not cert_path.exists() and not key_path.exists():
        key = ec.generate_private_key(ec.SECP256R1())
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
        now = datetime.now(timezone.utc)
        cert = (x509.CertificateBuilder()
                .subject_name(subject).issuer_name(subject).public_key(key.public_key())
                .serial_number(x509.random_serial_number())
                .not_valid_before(now - timedelta(minutes=5))
                .not_valid_after(now + timedelta(days=365))
                .add_extension(x509.SubjectAlternativeName([
                    x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))
                ]), critical=False)
                .sign(key, hashes.SHA256()))
        key_path.touch(mode=0o600, exist_ok=False)
        key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM,
                             serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
        cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert_path, key_path)
    return context


class NMSHandler(WebSocketHandler):
    def handshake(self):
        request = self.rfile.readline(8192).split()
        headers = parse_headers(self.rfile)
        if len(request) != 3 or request[:2] != [b"GET", PATH.encode()]:
            status = "404 Not Found"
        elif headers.get("Authorization") != f"Bearer {TOKEN}":
            status = "401 Unauthorized"
        elif headers.get("Upgrade", "").lower() != "websocket" or not headers.get("Sec-WebSocket-Key"):
            status = "400 Bad Request"
        else:
            response = self.make_handshake_response(headers["Sec-WebSocket-Key"])
            self.request.sendall(response.encode())
            self.handshake_done = self.valid_client = True
            self.server._new_client_(self)
            return
        self.request.sendall(f"HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".encode())
        self.keep_alive = False

    def send_pong(self, message):
        logging.info("Ping received")
        if not self.server.no_pong:
            super().send_pong(message)


def send(client, server, **frame):
    server.send_message(client, json.dumps({"v2": frame}))


def publish(server, topic, body):
    """Wrap body into a relay frame and send it to every client subscribed to topic."""
    delivered = []
    with server.publish_lock:
        for client in list(server.clients):
            if topic not in client.get("topics", ()):
                continue
            client["sequence"] += 1
            try:
                send(client, server, operation="relay", message={
                    "topic": topic, "sequence": client["sequence"], "body": body,
                })
            except OSError:
                client["sequence"] -= 1
                logging.warning("Client %s is gone, message dropped", client["id"])
                continue
            delivered.append({"clientId": client["id"], "sequence": client["sequence"]})
    logging.info("Published topic=%s delivered=%d", topic, len(delivered))
    return delivered


class ApiHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path.split("?")[0] != API_PATH:
            return self.reply(404, {"error": f"unknown path {self.path}"})
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return self.reply(400, {"error": "invalid Content-Length"})
        if length > MAX_BODY:
            return self.reply(413, {"error": f"body larger than {MAX_BODY} bytes"})
        try:
            request = json.loads(self.rfile.read(length)) if length else None
        except (ValueError, UnicodeDecodeError):
            return self.reply(400, {"error": "invalid JSON body"})
        if not isinstance(request, dict):
            return self.reply(400, {"error": "expected a JSON object"})
        topic = request.get("topic")
        if not isinstance(topic, str) or not topic:
            return self.reply(400, {"error": "topic is required"})
        if "body" not in request:
            return self.reply(400, {"error": "body is required"})
        delivered = publish(self.server.nms, topic, request["body"])
        self.reply(200, {"topic": topic, "delivered": len(delivered), "clients": delivered})

    def reply(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        logging.info("api %s", fmt % args)


def on_message(client, server, raw):
    ref, operation = None, "error"
    try:
        frame = json.loads(raw)["v2"]
        ref, operation = frame["ref"], frame["operation"]
        if operation == "heartbeat":
            send(client, server, ref=ref, operation=operation, response={"success": True})
            return
        if operation != "subscribe":
            raise ValueError("expected subscribe or heartbeat")
        if client["subscribed"]:
            raise ValueError("one multi-topic subscribe per connection")
        consumer = frame["consumerId"]
        topics = [topic["name"] for topic in frame["topics"]]
        if not consumer or not topics or not all(isinstance(t, str) and t for t in topics):
            raise ValueError("consumerId and topic names required")
        for topic in topics:
            send(client, server, operation=operation, ref=ref, consumerId=consumer,
                 response={"topic": topic, "success": True})
        client["subscribed"] = True
        client["topics"] = set(topics)
        logging.info("Subscribed consumer=%s topics=%s", consumer, topics)
    except (ValueError, KeyError, TypeError) as exc:
        send(client, server, ref=ref, operation=operation, response={"error": str(exc)})


def on_connect(client, server):
    client["subscribed"] = False
    client["topics"] = set()
    client["sequence"] = 0


def on_disconnect(client, server):
    if client is not None:
        logging.info("Client %s left topics=%s", client["id"], sorted(client["topics"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8443)
    parser.add_argument("--api-port", type=int, default=8081, help="0 disables the POST API")
    parser.add_argument("--no-pong", action="store_true", help="ignore Ping to test the client's timeout")
    args = parser.parse_args()
    logging.basicConfig(force=True, level=logging.INFO, format="%(asctime)s %(message)s")
    context = tls_context()
    with WebsocketServer(host="127.0.0.1", port=args.port) as server:
        server.RequestHandlerClass = NMSHandler
        server.socket = context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
        server.no_pong = args.no_pong
        server.publish_lock = Lock()
        server.set_fn_new_client(on_connect)
        server.set_fn_client_left(on_disconnect)
        server.set_fn_message_received(on_message)
        api = None
        if args.api_port:
            api = ThreadingHTTPServer(("127.0.0.1", args.api_port), ApiHandler)
            api.nms = server
            Thread(target=api.serve_forever, daemon=True).start()
            logging.info("POST API on http://127.0.0.1:%d%s", args.api_port, API_PATH)
        logging.info("Listening on wss://127.0.0.1:%d%s", args.port, PATH)
        try:
            server.run_forever()
        finally:
            if api is not None:
                api.shutdown()
                api.server_close()
