import os
import ssl
import subprocess
import tempfile
import threading
import unittest
import urllib.error
import uuid
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

from meshtelemetry.edge import Client, Spool, mark, record
from meshtelemetry.firmware import log_lines
from meshtelemetry.protocol import LOG_ROTATION, encode, now

DSN = os.environ.get("MESH_TEST_DSN")
FIXTURE = Path(__file__).parent / "fixtures" / "repeater-log.txt"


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
        t = now() - timedelta(minutes=4)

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
        start = now() - timedelta(minutes=5)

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
