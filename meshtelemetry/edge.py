"""Collect raw responses and deliver them in order from a bounded SQLite spool."""

import argparse
import base64
import gzip
import hashlib
import json
import logging
import os
import queue
import random
import shutil
import signal
import sqlite3
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter
from contextlib import closing
from pathlib import Path

from .protocol import (
    ID, INVENTORY, LOG_ROTATION, MAX_BATCH, MAX_CAPTURE, MAX_RECORDS, READ_ONLY, STATS,
    encode, event, intervals, now, timestamp,
)
from .serialio import EOF_REPLY, Repeater


class Spool:
    def __init__(self, path, limit):
        self.path = path
        self.limit = limit
        with closing(self.connect()) as db, db:
            # DELETE mode avoids an independently growing WAL file. Limit
            # logical backlog and database pages, and reuse freed pages.
            db.execute("PRAGMA journal_mode=DELETE")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS pending(
                    seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,
                    collected TEXT NOT NULL, data BLOB NOT NULL, plain_bytes INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS completed_job(id TEXT PRIMARY KEY, expires TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS backlog(id INTEGER PRIMARY KEY, bytes INTEGER, dropped INTEGER);
                INSERT OR IGNORE INTO backlog VALUES (1,0,0);
                CREATE TABLE IF NOT EXISTS log_rotation(
                    id INTEGER PRIMARY KEY CHECK(id=1), marker_seq INTEGER NOT NULL,
                    archive_bytes INTEGER NOT NULL, digest BLOB NOT NULL, head BLOB NOT NULL
                );
            """)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.execute("PRAGMA synchronous=FULL")
        db.execute(f"PRAGMA max_page_count={int((self.limit + 16 * 1024**2) // 4096)}")
        return db

    def put(self, records):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            used, dropped = db.execute("SELECT bytes,dropped FROM backlog").fetchone()
            for record, expires in records:
                plain = encode(record)
                data = gzip.compress(plain, compresslevel=1, mtime=0)
                if used + len(data) > self.limit:
                    dropped += 1
                    event("spool_full", logging.ERROR, command=record["command"], dropped=dropped)
                    continue
                db.execute(
                    "INSERT INTO pending(id,collected,data,plain_bytes) VALUES (?,?,?,?)",
                    (record["id"], record["collected_at"], data, len(plain)),
                )
                used += len(data)
                if expires:
                    db.execute("INSERT INTO completed_job VALUES (?,?)", (record["id"], expires))
            db.execute("UPDATE backlog SET bytes=?, dropped=? WHERE id=1", (used, dropped))
            db.execute("DELETE FROM completed_job WHERE expires < ?", (now().isoformat(),))

    def prepare_rotation(self, archive, marker, body):
        # The final dump and a reserved marker become durable together. The
        # upload worker holds the marker until serial readback confirms rotation.
        rows = []
        for item in (archive, marker):
            plain = encode(item)
            rows.append((item["id"], item["collected_at"], gzip.compress(plain, compresslevel=1, mtime=0), len(plain)))
        size = sum(len(row[2]) for row in rows)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            used = db.execute("SELECT bytes FROM backlog WHERE id=1").fetchone()[0]
            if used + size > self.limit:
                return False
            statement = "INSERT INTO pending(id,collected,data,plain_bytes) VALUES (?,?,?,?) RETURNING seq"
            db.execute(statement, rows[0]).fetchone()
            marker_seq = db.execute(statement, rows[1]).fetchone()[0]
            db.execute("INSERT INTO log_rotation VALUES (1,?,?,?,?)",
                       (marker_seq, len(body), hashlib.sha256(body).digest(), body[:128]))
            db.execute("UPDATE backlog SET bytes=bytes+? WHERE id=1", (size,))
        return True

    def pending_rotation(self):
        with closing(self.connect()) as db:
            return db.execute("SELECT archive_bytes,digest,head FROM log_rotation WHERE id=1").fetchone()

    def finish_rotation(self, erased):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if not erased:
                removed = db.execute("""DELETE FROM pending WHERE seq=(SELECT marker_seq FROM log_rotation WHERE id=1)
                                         RETURNING length(data)""").fetchone()
                db.execute("UPDATE backlog SET bytes=bytes-? WHERE id=1", removed)
            db.execute("DELETE FROM log_rotation WHERE id=1")

    def batch(self):
        records = []
        size = 32
        with closing(self.connect()) as db:
            for data, plain_bytes in db.execute(
                """SELECT data,plain_bytes FROM pending
                   WHERE NOT EXISTS (SELECT 1 FROM log_rotation WHERE pending.seq>=marker_seq)
                   ORDER BY seq LIMIT ?""", (MAX_RECORDS,)
            ):
                if size + plain_bytes + 1 > MAX_BATCH:
                    break
                records.append(gzip.decompress(data))
                size += plain_bytes + 1
        return records

    def acknowledge(self, ids):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            for delivery in ids:
                row = db.execute("DELETE FROM pending WHERE id=? RETURNING length(data)", (delivery,)).fetchone()
                if row:
                    db.execute("UPDATE backlog SET bytes=bytes-? WHERE id=1", row)

    def has_job(self, delivery):
        with closing(self.connect()) as db:
            return db.execute("SELECT 1 FROM completed_job WHERE id=?", (delivery,)).fetchone() is not None

    def status(self):
        with closing(self.connect()) as db:
            count, oldest = db.execute("SELECT count(*),min(collected) FROM pending").fetchone()
            size, dropped = db.execute("SELECT bytes,dropped FROM backlog").fetchone()
        return {
            "pending": count, "spool_bytes": size, "spool_dropped": dropped,
            "oldest_seconds": max(0, (now() - timestamp(oldest)).total_seconds()) if oldest else 0,
        }


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Client:
    def __init__(self, url, collector, token, ca_file=None, opener=None):
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.query or parsed.fragment:
            raise ValueError("central_url must be an HTTPS URL without credentials, query or fragment")
        self.url = url.rstrip("/")
        self.headers = {"Authorization": f"Bearer {token}", "X-Mesh-Collector": collector}
        self.opener = opener or urllib.request.build_opener(
            urllib.request.ProxyHandler({}), NoRedirect(),
            urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=ca_file)),
        )

    def request(self, path, body=None):
        headers = dict(self.headers)
        if body is not None:
            headers["Content-Type"] = "application/json"
            if len(body) >= 1024:
                headers["Content-Encoding"] = "gzip"
                body = gzip.compress(body, compresslevel=1, mtime=0)
        request = urllib.request.Request(self.url + path, body, headers)
        with self.opener.open(request, timeout=15) as response:
            data = response.read(65537)
        if len(data) > 65536:
            raise ValueError("central response too large")
        return json.loads(data)

    def upload(self, records):
        body = b'{"records":[' + b",".join(records) + b"]}"
        expected = [json.loads(record)["id"] for record in records]
        ack = self.request("/v1/ingest", body)["accepted"]
        if ack != expected:
            raise ValueError("acknowledgement does not match delivery")
        return ack


class Uploader(threading.Thread):
    def __init__(self, client, spool, stop):
        super().__init__(daemon=True)
        self.client = client
        self.spool = spool
        self.stop = stop
        self.settings = {}
        self.jobs = queue.Queue(maxsize=1)
        self.failures = 0
        self.last_ok = None

    def run(self):
        backoff, next_poll = 1, 0
        while not self.stop.is_set():
            try:
                batch = self.spool.batch()
                if batch:
                    self.spool.acknowledge(self.client.upload(batch))
                    self.last_ok = now().isoformat()
                if time.monotonic() >= next_poll:
                    response = self.client.request("/v1/work")
                    self.settings = response["intervals"]
                    if response["job"] and not self.jobs.full():
                        self.jobs.put_nowait(response["job"])
                    next_poll = time.monotonic() + 15
                    self.last_ok = now().isoformat()
                backoff = 1
                if not batch:
                    self.stop.wait(2)
            except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
                self.failures += 1
                event("delivery_failed", logging.WARNING, kind=type(error).__name__,
                      http_status=getattr(error, "code", None), retry_seconds=backoff)
                self.stop.wait(backoff + random.uniform(0, 0.5))
                backoff = min(120, backoff * 2)


class PiHealth:
    def __init__(self):
        self.previous = None

    def sample(self, path):
        values = {}
        try:
            current = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
            if self.previous:
                elapsed = sum(current) - sum(self.previous)
                idle = sum(current[3:5]) - sum(self.previous[3:5])
                if elapsed > 0:
                    values["cpu_pct"] = round(100 * (1 - idle / elapsed), 1)
            self.previous = current
        except (OSError, ValueError):
            pass
        try:
            memory = dict(line.split(":") for line in Path("/proc/meminfo").read_text().splitlines())
            total = int(memory["MemTotal"].split()[0])
            values["memory_pct"] = round(100 * (1 - int(memory["MemAvailable"].split()[0]) / total), 1)
        except (OSError, ValueError, KeyError):
            pass
        try:
            values["cpu_temp_c"] = round(int(Path("/sys/class/thermal/thermal_zone0/temp").read_text()) / 1000, 1)
        except (OSError, ValueError):
            pass
        disk = shutil.disk_usage(path)
        values["disk_pct"] = round(100 * disk.used / disk.total, 1)
        return values


def record(command, raw, status, started, delivery=None):
    elapsed, collected = started
    return {
        "id": delivery or str(uuid.uuid4()), "command": command,
        "started_at": collected, "collected_at": now().isoformat(),
        "duration_ms": round((time.monotonic() - elapsed) * 1000),
        "status": status, "raw_b64": base64.b64encode(raw).decode(),
    }


def mark():
    return time.monotonic(), now().isoformat()


def log_body(item):
    if item["status"] != "complete":
        return None
    lines = base64.b64decode(item["raw_b64"]).splitlines(keepends=True)
    if len(lines) < 2 or not EOF_REPLY.fullmatch(lines[-1]):
        return None
    for index, line in enumerate(lines[:-1]):
        if line.strip() == b"log":
            return b"".join(lines[index + 1:-1])
    return None


def host_clock_synchronized():
    try:
        result = subprocess.run(
            ["timedatectl", "show", "-p", "NTPSynchronized", "--value"],
            check=True, capture_output=True, text=True, timeout=2,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return result.stdout.strip() == "yes"


class PacketLogCollector:
    def __init__(self, spool, radio, capture, threshold):
        self.spool = spool
        self.radio = radio
        self.capture = capture
        self.threshold = threshold

    def collect(self):
        pending = self.spool.pending_rotation()
        item = self.capture("log")
        dump_finished = time.monotonic()
        body = log_body(item)
        if pending:
            self.verify(pending, item, body)
            return
        if body is not None and self.threshold and len(body) >= self.threshold:
            marker = record(LOG_ROTATION, encode({"archive_id": item["id"], "archive_bytes": len(body)}),
                            "complete", mark())
            if self.spool.prepare_rotation(item, marker, body):
                delay_ms = round((time.monotonic() - dump_finished) * 1000, 1)
                confirmed = self.radio.erase_archived_log()
                event("packet_log_erase_requested", archive_bytes=len(body), acknowledged=confirmed,
                      ms_after_dump=delay_ms)
                check = self.capture("log")
                self.verify(self.spool.pending_rotation(), check, log_body(check))
                return
            event("packet_log_rotation_waiting_for_spool", logging.WARNING, archive_bytes=len(body))
        self.spool.put([(item, None)])

    def verify(self, pending, item, body):
        if body is None:
            self.spool.put([(item, None)])
            return
        size, digest, head = pending
        if body and len(body) < size and body.startswith(head[:len(body)]):
            event("packet_log_rotation_readback_truncated", logging.WARNING, archive_bytes=size, read_bytes=len(body))
            self.spool.put([({**item, "status": "malformed"}, None)])
            return
        erased = len(body) < size or hashlib.sha256(body[:size]).digest() != digest
        self.spool.finish_rotation(erased)
        if not erased:
            event("packet_log_erase_unverified", logging.WARNING, archive_bytes=size)
        self.spool.put([(item, None)])


def run(config, token, stop):
    from .discovery_edge import Discovery
    from .repeater_settings import POSITION_COMMAND, apply_position

    if not ID.fullmatch(config["collector_id"]):
        raise ValueError("invalid collector ID")
    limit = config.get("spool_mib", 128)
    if type(limit) is not int or not 8 <= limit <= 2048:
        raise ValueError("spool_mib must be 8–2048")
    rotate_bytes = config.get("log_rotate_bytes", 0)
    if type(rotate_bytes) is not int or (rotate_bytes != 0 and not 2048 <= rotate_bytes <= MAX_CAPTURE):
        raise ValueError("log_rotate_bytes must be 0 or between 2048 bytes and the capture limit")
    enable_log = config.get("enable_packet_log", True)
    spool = Spool(config["spool"], limit * 1024**2)
    client = Client(config["central_url"], config["collector_id"], token, config.get("ca_file"))
    client.headers["X-Mesh-Repeater-Position"] = "1"
    if enable_log:
        client.headers["X-Mesh-Discovery"] = "1"
    uploader = Uploader(client, spool, stop)
    uploader.start()
    radio = Repeater(config.get("serial", "auto"), config.get("baud", 115200), config.get("log_timeout", 60))
    commands = {
        "inventory": INVENTORY, "stats": STATS, "neighbors": ("neighbors",),
        "clock": ("clock",), "health": ("health",), "log": ("log",),
    }
    due = dict.fromkeys(commands, 0)
    health, outcomes = PiHealth(), Counter()
    log_enabled = False
    last_log = None

    def capture(command, delivery=None):
        nonlocal last_log
        started = mark()
        response = radio.command(command)
        outcomes[response.status] += 1
        if command == "log" and response.status == "complete":
            last_log = now().isoformat()
        if response.status not in {"complete", "serial_backoff"}:
            event("serial_command_failed", logging.WARNING, command=command, status=response.status)
        return record(command, response.raw, response.status, started, delivery)

    def emit_discovery(data):
        spool.put([(record("discovery", encode(data), "complete", mark()), None)])

    discovery = Discovery(radio, capture, spool, emit_discovery, host_clock_synchronized, config["collector_id"])
    log_collector = PacketLogCollector(spool, radio, capture, rotate_bytes if enable_log else 0)
    try:
        while not stop.is_set():
            current = time.monotonic()
            schedule = intervals({**config.get("intervals", {}), **uploader.settings})
            records = []
            if radio.port is None:
                log_enabled = False
            if enable_log and not log_enabled and current >= radio.ready_at:
                result = capture("log start")
                records.append((result, None))
                log_enabled = result["status"] == "complete"
                if not log_enabled and radio.port is not None:
                    radio.close()
                    radio.ready_at = time.monotonic() + 60
            if not uploader.jobs.empty():
                job = uploader.jobs.get_nowait()
                delivery = str(uuid.UUID(job["id"]))
                command, expiry = job["command"], timestamp(job["expires_at"])
                if now() < expiry and not spool.has_job(delivery):
                    if command == "discovery" and enable_log and not discovery.active:
                        spool.put(records)
                        records.clear()
                        discovery.start(job["request"])
                    elif command == POSITION_COMMAND:
                        started = mark()
                        status, value = apply_position(radio, job["request"])
                        result = record(command, encode(value), status, started, delivery)
                        spool.put([(result, expiry.isoformat())])
                    elif command in READ_ONLY or (command == "log start" and enable_log):
                        records.append((capture(command, delivery), expiry.isoformat()))
            discovery.poll()
            for group, group_commands in commands.items():
                if due[group] > current:
                    continue
                due[group] = current + schedule[group]
                if group == "log":
                    if records:
                        spool.put(records)
                        records.clear()
                    if not stop.is_set():
                        log_collector.collect()
                    continue
                for command in group_commands:
                    if stop.is_set():
                        break
                    if command == "health":
                        values = health.sample(spool.path)
                        values.update(spool.status(), serial_connected=radio.port is not None,
                                      outcomes=dict(outcomes), upload_failures=uploader.failures,
                                      last_upload=uploader.last_ok, last_log=last_log)
                        result = record(command, encode(values), "complete", mark())
                    else:
                        result = capture(command)
                    records.append((result, None))
            if records:
                spool.put(records)
            stop.wait(0.5)
    finally:
        stop.set()
        radio.close()
        uploader.join(timeout=16)


def choose_config(configs, current):
    if current is not None and Path(configs[current]["serial"]).exists():
        return current
    for path, config in configs.items():
        if Path(config["serial"]).exists():
            return path
    return current


def supervise(config_paths, stop):
    configs = {path: json.loads(Path(path).read_text()) for path in config_paths}
    if len(configs) != len(config_paths) or "CREDENTIALS_DIRECTORY" in os.environ:
        raise ValueError("multiple collectors require distinct configurations and token files")
    for field in ("serial", "collector_id", "spool", "token_file"):
        if len({config[field] for config in configs.values()}) != len(configs):
            raise ValueError(f"collector configurations must have distinct {field} values")
    if any(not config["serial"].startswith("/dev/serial/by-id/") for config in configs.values()):
        raise ValueError("multiple collectors require explicit USB serial identities")

    current, collector = None, None
    try:
        while not stop.is_set():
            selected = choose_config(configs, current)
            if selected != current or (selected is not None and collector.poll() is not None):
                if collector is not None and collector.poll() is None:
                    collector.terminate()
                    collector.wait(timeout=80)
                current = selected
                if stop.is_set():
                    break
                event("collector_selected", collector=configs[current]["collector_id"])
                collector = subprocess.Popen([sys.executable, "-B", "-m", "meshtelemetry.edge", "--config", current])
            stop.wait(2)
    finally:
        if collector is not None and collector.poll() is None:
            collector.terminate()
            collector.wait(timeout=80)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, action="append")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    os.umask(0o077)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    if len(args.config) > 1:
        return supervise(args.config, stop)
    config = json.loads(Path(args.config[0]).read_text())
    token_file = Path(os.environ["CREDENTIALS_DIRECTORY"]) / "token" if "CREDENTIALS_DIRECTORY" in os.environ else Path(config["token_file"])
    token = token_file.read_text().strip()
    if len(token) < 32:
        raise ValueError("collector token is too short")
    run(config, token, stop)


if __name__ == "__main__":
    main()
