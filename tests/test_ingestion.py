import os
import ssl
import subprocess
import tempfile
import threading
import unittest
import urllib.error
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

from meshtelemetry.edge import Client, Spool, choose_config, mark, record
from meshtelemetry.firmware import log_lines
from meshtelemetry.protocol import LOG_ROTATION, encode

DSN = os.environ.get("MESH_TEST_DSN")
FIXTURE = Path(__file__).parent / "fixtures" / "repeater-log.txt"
FIXTURE_CAPTURE_TIME = datetime(2024, 12, 12, 13, 25, tzinfo=UTC)


class CollectorSelectionTests(unittest.TestCase):
    def test_switches_only_to_an_attached_radio(self):
        with tempfile.TemporaryDirectory() as temp:
            p1, heltec = Path(temp) / "p1", Path(temp) / "heltec"
            configs = {"p1": {"serial": p1}, "heltec": {"serial": heltec}}
            self.assertIsNone(choose_config(configs, None))
            heltec.touch()
            self.assertEqual(choose_config(configs, None), "heltec")
            p1.touch()
            self.assertEqual(choose_config(configs, "heltec"), "heltec")
            heltec.unlink()
            self.assertEqual(choose_config(configs, "heltec"), "p1")
            p1.unlink()
            self.assertEqual(choose_config(configs, "p1"), "p1")


@unittest.skipUnless(DSN, "set MESH_TEST_DSN to a disposable PostgreSQL database")
class IngestionTests(unittest.TestCase):
    def test_authenticated_delivery_and_reconciliation(self):
        from meshtelemetry.admin import migrate, run
        from meshtelemetry.database import connect, digest_token
        from meshtelemetry.processing import process_one
        from meshtelemetry.server import Server

        collector = "integration-" + uuid.uuid4().hex[:12]
        token = uuid.uuid4().hex + uuid.uuid4().hex
        with connect(DSN) as db:
            migrate(db, timescale=False)
            db.execute("INSERT INTO mesh.device(id,display_name) VALUES (%s,%s)", (collector, collector))
            db.execute("INSERT INTO mesh.collector(id,device_id,token_sha256) VALUES (%s,%s,%s)",
                       (collector, collector, digest_token(token)))
        t = FIXTURE_CAPTURE_TIME

        def capture(command, raw, offset, status="complete"):
            item = record(command, raw, status, mark())
            timestamp = (t + timedelta(seconds=offset)).isoformat()
            item.update(started_at=timestamp, collected_at=timestamp)
            return item

        def core(uptime, offset):
            raw = ('stats-core\r\n  -> {"battery_mv":4100,"uptime_secs":%d,"errors":0,"queue_len":0}\r\n' % uptime).encode()
            return capture("stats-core", raw, offset)

        raw = FIXTURE.read_bytes()
        joined = raw.replace(b"  ->    EOF", (log_lines(raw)[-1] + "\n  -> EOF").encode())
        items = [
            core(300, 0), capture("log", raw, 1),
            capture("log", raw, 61), capture("log", raw[:-14], 91, "timeout"),
            capture("log", joined, 121), core(5, 150),
        ]
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            subprocess.run([
                "openssl", "req", "-new", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
                "-nodes", "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                "-keyout", str(directory/"key"), "-out", str(directory/"cert"),
            ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(directory/"cert", directory/"key")
            with Server(("127.0.0.1", 0), DSN + " host=127.0.0.1 port=1", context) as server:
                service = threading.Thread(target=server.serve_forever, daemon=True)
                service.start()
                try:
                    address = f"https://127.0.0.1:{server.server_port}"
                    spool = Spool(directory/"spool.sqlite", 1024**2)
                    spool.put([(item, None) for item in items])
                    client = Client(address, collector, token, str(directory/"cert"))
                    with self.assertRaises(urllib.error.HTTPError) as error:
                        client.upload(spool.batch())
                    self.assertEqual(error.exception.code, 503)
                    spool = Spool(directory/"spool.sqlite", 1024**2)
                    batch = spool.batch()
                    self.assertEqual(len(batch), len(items))
                    server.dsn = DSN
                    unauthenticated = Client(address, collector, "x"*40, str(directory/"cert"))
                    with self.assertRaises(urllib.error.HTTPError) as error:
                        unauthenticated.upload(batch)
                    self.assertEqual(error.exception.code, 401)
                    self.assertEqual(client.upload(batch), client.upload(batch))
                    spool.acknowledge(client.upload(batch))
                    self.assertEqual(spool.status()["pending"], 0)
                finally:
                    server.shutdown()
                    service.join(5)
        while process_one(DSN):
            pass
        with connect(DSN) as db:
            receipts = db.execute("SELECT count(*) AS n FROM mesh.receipt WHERE collector_id=%s", (collector,)).fetchone()
            self.assertEqual(receipts["n"], 6)
            packets = db.execute("SELECT count(*) AS n FROM mesh.packet WHERE device_id=%s", (collector,)).fetchone()
            self.assertEqual(packets["n"], len(log_lines(raw)) + 1)
            recent = db.execute("SELECT line_count,new_count,covered_from FROM mesh.log_snapshot WHERE device_id=%s ORDER BY time",
                                (collector,)).fetchall()
            self.assertEqual([row["new_count"] for row in recent], [9, 0, 1])
            self.assertIsNotNone(recent[1]["covered_from"])
            self.assertIsNone(recent[2]["covered_from"])
            reboot = db.execute("SELECT epoch FROM mesh.device WHERE id=%s", (collector,)).fetchone()
            self.assertEqual(reboot["epoch"], 1)
            quiet = db.execute(
                "SELECT rx,tx,coverage_pct FROM mesh.traffic(%s,%s,%s,30) ORDER BY time",
                (collector, t + timedelta(seconds=1), t + timedelta(seconds=121)),
            ).fetchall()
            self.assertEqual([(row["rx"], row["tx"], row["coverage_pct"]) for row in quiet],
                             [(0, 0, 100), (0, 0, 100), (None, None, 0), (None, None, 0)])
            started = run(db, SimpleNamespace(action="placement-start", device=collector, label="Loft",
                                              antenna="Fixture", height=4.0, start=t, end=None, notes=None))
            self.assertIsNone(started["ended_at"])
            ended = run(db, SimpleNamespace(action="placement-finish", device=collector,
                                            end=t+timedelta(seconds=120), notes="Finished"))
            self.assertEqual(ended["id"], started["id"])
            coverage = db.execute("SELECT valid_seconds FROM mesh.placement_metrics WHERE id=%s",
                                  (started["id"],)).fetchone()
            self.assertEqual(coverage["valid_seconds"], 60)

    def test_confirmed_rotation_preserves_repeated_lines_in_new_file(self):
        from meshtelemetry.admin import migrate
        from meshtelemetry.database import accept, connect, digest_token
        from meshtelemetry.processing import process_one

        device = "rotation-" + uuid.uuid4().hex[:12]
        token = uuid.uuid4().hex + uuid.uuid4().hex
        with connect(DSN) as db:
            migrate(db, timescale=False)
            db.execute("INSERT INTO mesh.device(id,display_name) VALUES (%s,%s)", (device, device))
            db.execute("INSERT INTO mesh.collector(id,device_id,token_sha256) VALUES (%s,%s,%s)",
                       (device, device, digest_token(token)))
        start = FIXTURE_CAPTURE_TIME

        def capture(command, raw, offset):
            item = record(command, raw, "complete", mark())
            stamp = (start + timedelta(seconds=offset)).isoformat()
            return {**item, "started_at": stamp, "collected_at": stamp}

        full = FIXTURE.read_bytes()
        archive = capture("log", full, 0)
        marker = capture(LOG_ROTATION, encode({"archive_id": archive["id"], "archive_bytes": len(full)}), 1)
        empty = capture("log", b"log\r\n  -> EOF\r\n", 2)
        last_line = log_lines(full)[-1].encode()
        new = b"log\r\n" + last_line + b"\n  -> EOF\r\n"
        items = [archive, marker, empty, capture("log", new, 3), capture("log", new, 4)]
        self.assertEqual(accept(DSN, device, token, items), accept(DSN, device, token, items))
        while process_one(DSN):
            pass
        with connect(DSN) as db:
            rows = db.execute("SELECT transition,new_count,covered_from FROM mesh.log_snapshot WHERE device_id=%s ORDER BY time",
                              (device,)).fetchall()
            self.assertEqual([(r["transition"], r["new_count"]) for r in rows],
                             [("initial", 9), ("rotation_empty", 0), ("rotation", 1), ("continuous", 0)])
            self.assertIsNone(rows[1]["covered_from"])
            events = db.execute("SELECT kind FROM mesh.event WHERE device_id=%s ORDER BY time", (device,)).fetchall()
            self.assertEqual([r["kind"] for r in events], ["packet_log_rotated"])

    def test_packet_log_ignores_entries_older_than_thirty_days_at_capture(self):
        from meshtelemetry.admin import migrate
        from meshtelemetry.database import accept, connect, digest_token
        from meshtelemetry.processing import process_one

        device = "log-age-" + uuid.uuid4().hex[:12]
        token = uuid.uuid4().hex + uuid.uuid4().hex
        with connect(DSN) as db:
            migrate(db, timescale=False)
            db.execute("INSERT INTO mesh.device(id,display_name) VALUES (%s,%s)", (device, device))
            db.execute("INSERT INTO mesh.collector(id,device_id,token_sha256) VALUES (%s,%s,%s)",
                       (device, device, digest_token(token)))

        captured = FIXTURE_CAPTURE_TIME
        earliest = captured - timedelta(days=30)
        baseline = earliest - timedelta(seconds=30)
        recent = captured - timedelta(seconds=4)
        latest = captured + timedelta(seconds=90)

        def dump(when, packet_times):
            lines = [stamp.strftime("%H:%M:%S - %d/%m/%Y U") +
                     ": RX, len=50 (type=2, route=F, payload_len=20) SNR=2 RSSI=-112 score=965"
                     for stamp in packet_times]
            raw = "\n".join(("log", *lines, "  -> EOF", "")).encode()
            item = record("log", raw, "complete", mark())
            return {**item, "started_at": when.isoformat(), "collected_at": when.isoformat()}

        mixed = [baseline, earliest - timedelta(seconds=1), earliest, recent]
        items = [
            dump(captured - timedelta(minutes=1), [baseline]),
            dump(captured, mixed),
            dump(captured + timedelta(minutes=1), mixed),
            dump(captured + timedelta(minutes=2), [*mixed, latest]),
        ]
        accept(DSN, device, token, items)
        while process_one(DSN):
            pass

        with connect(DSN) as db:
            packets = db.execute("SELECT event_time FROM mesh.packet WHERE device_id=%s ORDER BY sequence",
                                 (device,)).fetchall()
            self.assertEqual([row["event_time"] for row in packets], [baseline, earliest, recent, latest])
            self.assertEqual(db.execute("SELECT sum(count) AS total FROM mesh.packet_hourly WHERE device_id=%s",
                                        (device,)).fetchone()["total"], 4)
            snapshots = db.execute("SELECT new_count,covered_from,parse_errors FROM mesh.log_snapshot "
                                   "WHERE device_id=%s ORDER BY time", (device,)).fetchall()
            self.assertEqual([row["new_count"] for row in snapshots], [1, 2, 0, 1])
            self.assertIsNone(snapshots[1]["covered_from"])
            self.assertEqual(snapshots[1]["parse_errors"], 0)
            self.assertIsNotNone(snapshots[-1]["covered_from"])
            events = db.execute("SELECT kind, detail FROM mesh.event WHERE device_id=%s ORDER BY time",
                                (device,)).fetchall()
            self.assertEqual(events, [{"kind": "packet_log_old_entries_ignored", "detail": {"count": 1}}])
