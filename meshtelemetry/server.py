"""Private, authenticated TLS ingestion and central processing service."""

import argparse
import gzip
import hmac
import io
import json
import logging
import signal
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg

from . import integrations, repeater_control
from .companion_data import sign_work
from .database import AuthError, DeliveryConflict, accept, connect, credentials, work
from .processing import process_next
from .protocol import ID, MAX_BATCH, encode, event


def clean(dsn, policy):
    with connect(dsn) as db:
        for table, column, days in (
            ("raw_response", "accepted_at", policy["raw_days"]),
            ("packet", "collected_at", policy["packet_days"]),
            ("stat", "time", policy["statistics_days"]),
            ("packet_hourly", "time", policy["statistics_days"]),
            ("command_sample", "time", policy["statistics_days"]),
            ("advert_reception", "received_at", policy["packet_days"]),
            ("external_observation", "received_at", policy["packet_days"]),
            ("collector_health", "time", policy["statistics_days"]),
            ("neighbor_scan", "time", policy["statistics_days"]),
            ("neighbor_observation", "time", policy["statistics_days"]),
            ("log_snapshot", "time", policy["statistics_days"]),
            ("event", "time", policy["statistics_days"]),
            ("diagnostic", "expires_at", policy["raw_days"]),
            ("receipt", "accepted_at", policy["receipt_days"]),
        ):
            condition = {
                "raw_response": " AND processed_at IS NOT NULL",
                "receipt": """ AND NOT EXISTS (SELECT 1 FROM mesh.raw_response r
                              WHERE r.collector_id=mesh.receipt.collector_id
                                AND r.delivery_id=mesh.receipt.delivery_id)""",
            }.get(table, "")
            # A fresh backlog can make historical event_time misleading for
            # retention. Keep packet observations by collection time.
            db.execute(f"DELETE FROM mesh.{table} WHERE {column}<now()-(%s * interval '1 day'){condition}", (days,))


def processor(dsn, stop, policy):
    from .discovery import expire_unclaimed

    next_expiry = 0.0
    next_cleanup = 0.0
    backoff = 1
    while not stop.is_set():
        try:
            with connect(dsn) as db:
                while not stop.is_set():
                    processed = process_next(db)
                    if time.monotonic() >= next_expiry:
                        with db.transaction():
                            expire_unclaimed(db)
                        next_expiry = time.monotonic() + 15
                    if time.monotonic() >= next_cleanup:
                        clean(dsn, policy)
                        next_cleanup = time.monotonic() + 1800
                    if not processed:
                        stop.wait(1)
                    backoff = 1
        except (psycopg.Error, OSError) as error:
            event("central_processing_retry", logging.ERROR, kind=type(error).__name__,
                  sqlstate=getattr(error, "sqlstate", None), retry_seconds=backoff)
            stop.wait(backoff)
            backoff = min(60, backoff * 2)


class Handler(BaseHTTPRequestHandler):
    server_version = "MeshTelemetry/1"
    sys_version = ""

    def log_message(self, *_):
        pass

    def response(self, status, value=None):
        body = encode(value if value is not None else {"status": status})
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def auth(self):
        collector = self.headers.get("X-Mesh-Collector", "")
        header = self.headers.get("Authorization", "")
        if not ID.fullmatch(collector) or not header.startswith("Bearer ") or not 32 <= len(header[7:]) <= 256:
            raise AuthError()
        return collector, header[7:]

    def body(self):
        size = int(self.headers.get("Content-Length", "0"))
        if size <= 0 or size > MAX_BATCH or self.headers.get("Transfer-Encoding") is not None:
            raise ValueError("invalid request size or framing")
        raw = self.rfile.read(size)
        if len(raw) != size:
            raise ValueError("incomplete request")
        encoding = self.headers.get("Content-Encoding", "identity")
        if encoding == "gzip":
            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as compressed:
                raw = compressed.read(MAX_BATCH + 1)
        elif encoding != "identity":
            raise ValueError("unsupported encoding")
        if len(raw) > MAX_BATCH:
            raise ValueError("uncompressed request is too large")
        return json.loads(raw)

    def dispatch(self):
        dsn = self.server.dsn
        if self.command == "GET" and self.path == "/ready":
            with connect(dsn) as db:
                db.execute("SELECT 1 FROM mesh.collector LIMIT 1").fetchone()
            return 200, {"database": "ready"}
        if self.command == "GET" and self.path == "/v1/work":
            return 200, work(dsn, *self.auth(),
                             repeater_position=self.headers.get("X-Mesh-Repeater-Position") == "1",
                             discovery=self.headers.get("X-Mesh-Discovery") == "1")
        if self.path == "/v1/repeater-settings" or self.path.startswith("/v1/repeater-settings/"):
            token = self.server.repeater_control_token
            if not token or not hmac.compare_digest(
                    self.headers.get("Authorization", "").encode(), b"Bearer " + token):
                return 401, {"error": "repeater settings authentication failed"}
            if self.command == "POST" and self.path == "/v1/repeater-settings":
                return repeater_control.submit(dsn, self.body())
            if self.command == "GET" and self.path.startswith("/v1/repeater-settings/"):
                return repeater_control.status(dsn, self.path.rsplit("/", 1)[1])
        if self.path == "/v1/companion/sign":
            collector, token = self.auth()
            active = self.server.integration_active
            answer = self.body() if self.command == "POST" else None
            return 200, sign_work(dsn, collector, token, active, answer)
        if self.command == "POST" and self.path == "/v1/ingest":
            collector, token = self.auth()
            body = self.body()
            if not isinstance(body, dict) or set(body) != {"records"}:
                raise ValueError("invalid request fields")
            return 200, {"accepted": accept(dsn, collector, token, body["records"])}
        return 404, {"error": "unknown endpoint"}

    def handle_request(self):
        try:
            status, result = self.dispatch()
        except AuthError:
            status, result = 401, {"error": "collector authentication failed"}
        except DeliveryConflict:
            status, result = 409, {"error": "delivery ID already has different content"}
        except (AttributeError, ValueError, TypeError, EOFError, gzip.BadGzipFile, RecursionError):
            status, result = 400, {"error": "invalid request"}
        except psycopg.Error as error:
            event("database_unavailable", logging.ERROR, kind=type(error).__name__, sqlstate=error.sqlstate)
            status, result = 503, {"error": "durable storage unavailable"}
        except OSError:
            return
        try:
            self.response(status, result)
        except OSError:
            pass

    do_GET = handle_request
    do_POST = handle_request


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, dsn, tls, integration_active=(), repeater_control_token=None):
        super().__init__(address, Handler)
        self.dsn = dsn
        self.tls = tls
        self.integration_active = integration_active
        self.repeater_control_token = repeater_control_token
        self.capacity = threading.BoundedSemaphore(12)

    def process_request(self, request, address):
        if self.capacity.acquire(blocking=False):
            try:
                super().process_request(request, address)
            except BaseException:
                self.capacity.release()
                raise
        else:
            self.shutdown_request(request)

    def process_request_thread(self, request, address):
        try:
            request.settimeout(12)
            with self.tls.wrap_socket(request, server_side=True) as ready:
                self.finish_request(ready, address)
        except (OSError, ssl.SSLError):
            pass
        finally:
            self.shutdown_request(request)
            self.capacity.release()


def read_config(path):
    return json.loads(Path(path).read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    config = read_config(args.config)
    dsn = credentials("database", config.get("database_file"))
    policy = {"raw_days": 30, "packet_days": 180, "statistics_days": 730, "receipt_days": 400}
    policy.update(config.get("retention", {}))
    if any(type(value) is not int or value < 1 for value in policy.values()):
        raise ValueError("retention requires positive day counts")
    if policy["receipt_days"] < max(policy["raw_days"], policy["packet_days"], 365):
        raise ValueError("receipt retention must cover raw data, packet retention and up to 365 days of retries")
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.minimum_version = ssl.TLSVersion.TLSv1_2
    import os
    key = Path(os.environ["CREDENTIALS_DIRECTORY"]) / "tls_key" if "CREDENTIALS_DIRECTORY" in os.environ else config["tls_key"]
    tls.load_cert_chain(config["tls_cert"], key)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    worker = threading.Thread(target=processor, args=(dsn, stop, policy), daemon=True)
    cfg = integrations.policy(config.get("integrations", {}))
    publisher = threading.Thread(target=integrations.run, args=(dsn, cfg, stop), daemon=True)
    control_file = config.get("repeater_control_token_file")
    control_token = credentials("repeater_control_token", control_file).encode() if control_file else None
    if control_token is not None and len(control_token) < 32:
        raise ValueError("repeater control token is too short")
    with Server((config.get("bind", "127.0.0.1"), config.get("port", 8445)), dsn, tls,
                integrations.active(cfg), control_token) as server:
        server.timeout = 0.5
        worker.start()
        publisher.start()
        event("central_listening", address=server.server_address[0], port=server.server_address[1])
        while not stop.is_set():
            server.handle_request()
    worker.join(timeout=30)
    publisher.join(timeout=25)


if __name__ == "__main__":
    main()
