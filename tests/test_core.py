import json
import os
import pty
import tempfile
import threading
import time
import unittest
from datetime import UTC, datetime
from pathlib import Path

from meshtelemetry import firmware as fw
from meshtelemetry.edge import PacketLogCollector, Spool, mark, record
from meshtelemetry.protocol import LOG_ROTATION
from meshtelemetry.serialio import Repeater

FIXTURE = Path(__file__).parent / "fixtures" / "repeater-log.txt"
CORE = b'stats-core\r\n  -> {"battery_mv":4031,"uptime_secs":609,"errors":0,"queue_len":0}\r\n'


class FirmwareTests(unittest.TestCase):
    def test_sample_and_optional_fields(self):
        records = [fw.packet(line) for line in fw.log_lines(FIXTURE.read_bytes())]
        self.assertEqual(len(records), 9)
        time, direction, length, payload, kind, name, route, rssi, snr, score, src, dst = records[0]
        self.assertEqual(time, datetime(2024, 12, 12, 11, 32, 25, tzinfo=UTC))
        self.assertEqual((direction, length, payload, kind, route, rssi, snr, score, src, dst),
                         ("RX", 50, 20, 2, "Flood", -112, 2, 965, "A1", "B2"))
        self.assertEqual(records[2][7:10], (None, None, None))
        self.assertEqual(records[-1][6], "Direct")

    def test_unknown_malformed_and_incomplete(self):
        line = fw.log_lines(FIXTURE.read_bytes())[0]
        self.assertEqual(fw.packet(line.replace("type=2", "type=14"))[5], "Unknown (14)")
        self.assertEqual(fw.packet(line.replace("type=2", "type=15"))[5], "Raw custom")
        with self.assertRaises(ValueError):
            fw.packet(line.replace("12/12/2024", "32/12/2024"))
        with self.assertRaises(ValueError):
            fw.log_lines(FIXTURE.read_bytes().split(b"  ->")[0])

    def test_identical_entries_keep_their_occurrences(self):
        sequence = fw.fingerprints
        cases = [
            (["a", "a"], ["a", "a"], (2, "continuous")),
            (["a", "a"], ["a", "a", "a"], (2, "continuous")),
            (["a", "a", "b", "a"], ["b", "a", "a"], (2, "rolled")),
            (["a", "b"], ["a"], (1, "truncated")),
            (["a", "b"], [], (0, "empty")),
            (["a", "b"], ["c"], (0, "discontinuous")),
        ]
        for old, new, expected in cases:
            with self.subTest(old=old, new=new):
                self.assertEqual(fw.overlap(sequence(old), sequence(new)), expected)

    def test_neighbors_age_is_relative_and_snr_is_quarter_db(self):
        instant = datetime.now(UTC)
        raw = b"neighbors\r\n  -> DEADC0DE:23:-4\nCAFEBABE:9:13\r\n"
        items = fw.neighbors(raw, instant)
        self.assertEqual(items[0][0], "DEADC0DE")
        self.assertEqual((instant - items[0][2]).total_seconds(), 23)
        self.assertEqual(items[1][3], 3.25)
        self.assertEqual(fw.neighbors(b"neighbors\r\n  -> -none-\r\n", instant), [])

    def test_counter_reset_and_wrap(self):
        old = {"tx_air_secs": 5, "rx_air_secs": 7}
        new = {"tx_air_secs": 1, "rx_air_secs": 10}
        self.assertEqual(fw.counter_deltas("stats-radio", old, new, 30), ({}, {"tx_air_secs": "reset"}))
        old["tx_air_secs"] = 4294967
        self.assertEqual(fw.counter_deltas("stats-radio", old, new, 30),
                         ({"tx_air_secs": 1, "rx_air_secs": 3}, {"tx_air_secs": "wrap"}))
        self.assertEqual(fw.stats("stats-core", CORE)["battery_mv"], 4031)


class SpoolTests(unittest.TestCase):
    def test_queue_survives_restart_and_only_acknowledged_rows_leave(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "spool.sqlite"
            queue = Spool(path, 1024**2)
            items = [record("stats-core", CORE, "complete", mark()) for _ in range(2)]
            queue.put([(item, None) for item in items])
            self.assertEqual(queue.status()["pending"], 2)
            queue = Spool(path, 1024**2)
            self.assertEqual([json.loads(row) for row in queue.batch()], items)
            queue.acknowledge([items[0]["id"], items[0]["id"]])
            self.assertEqual([json.loads(row) for row in queue.batch()], items[1:])
            self.assertGreater(queue.status()["spool_bytes"], 0)

    def test_capacity_drops_the_new_record(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = Spool(Path(directory) / "spool.sqlite", 500)
            first = record("stats-core", CORE, "complete", mark())
            large = record("log", os.urandom(2048), "complete", mark())
            queue.put([(first, None), (large, None)])
            self.assertEqual(queue.status()["spool_dropped"], 1)
            self.assertEqual([json.loads(row) for row in queue.batch()], [first])


class RotationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "spool.sqlite"
        self.spool = Spool(self.path, 1024**2)
        self.body = b"a packet line\n" * 170
        self.commands = []
        self.status = "complete"
        self.fail = None

    def collect(self):
        PacketLogCollector(self.spool, self, self.capture, 2048).collect()

    def capture(self, command):
        self.commands.append(command)
        raw = b"log\r\n" + self.body + b"  -> EOF\r\n"
        return record(command, raw, self.status, mark())

    def erase_archived_log(self):
        self.commands.append("log erase")
        persisted = Spool(self.path, 1024**2)
        self.assertIsNotNone(persisted.pending_rotation())
        self.assertEqual([json.loads(row)["command"] for row in persisted.batch()][-1], "log")
        if self.fail == "before":
            raise RuntimeError("simulated power loss before erase")
        self.body = b"a newly logged packet\n"
        if self.fail == "after":
            raise RuntimeError("simulated power loss after erase")
        return True

    def queued(self):
        return [json.loads(row)["command"] for row in self.spool.batch()]

    def test_rotation_uses_local_archive_and_emits_marker_before_new_log(self):
        self.collect()
        self.assertEqual(self.commands, ["log", "log erase", "log"])
        self.assertEqual(self.queued(), ["log", LOG_ROTATION, "log"])
        self.assertIsNone(self.spool.pending_rotation())

    def test_interruption_before_erase_keeps_the_old_log_and_late_packets(self):
        self.fail = "before"
        with self.assertRaises(RuntimeError):
            self.collect()
        self.spool = Spool(self.path, 1024**2)
        self.assertEqual(self.queued(), ["log"])
        self.body += b"written while the collector was away\n"
        self.collect()
        self.assertEqual(self.commands, ["log", "log erase", "log"])
        self.assertEqual(self.queued(), ["log", "log"])
        self.assertIsNone(self.spool.pending_rotation())

    def test_interruption_after_erase_recovers_marker_without_erasing_again(self):
        self.fail = "after"
        with self.assertRaises(RuntimeError):
            self.collect()
        self.spool = Spool(self.path, 1024**2)
        self.spool.acknowledge([json.loads(self.spool.batch()[0])["id"]])
        self.assertEqual(self.queued(), [])
        self.collect()
        self.assertEqual(self.commands, ["log", "log erase", "log"])
        self.assertEqual(self.queued(), [LOG_ROTATION, "log"])

    def test_incomplete_dump_or_full_spool_cannot_erase(self):
        self.status = "timeout"
        self.collect()
        self.assertEqual(self.commands, ["log"])
        self.assertIsNone(self.spool.pending_rotation())
        self.status = "complete"
        self.spool = Spool(self.path, 200)
        self.collect()
        self.assertEqual(self.commands, ["log", "log"])
        self.assertIsNone(self.spool.pending_rotation())


class FramingTests(unittest.TestCase):
    def test_disconnect_reconnect_and_echo_framing(self):
        try:
            import serial
        except ImportError:
            self.skipTest("pyserial not installed")
        with tempfile.TemporaryDirectory() as directory:
            link = Path(directory) / "serial"
            radio = Repeater(str(link), log_timeout=1)
            for attempt in range(2):
                master, slave = pty.openpty()
                link.unlink(missing_ok=True)
                link.symlink_to(os.ttyname(slave))

                def reply():
                    if os.read(master, 1024) == b"stats-core\r":
                        os.write(master, b"  -> stale\r\n" + CORE[:15])
                        time.sleep(0.03)
                        os.write(master, CORE[15:])

                worker = threading.Thread(target=reply, daemon=True)
                worker.start()
                result = radio.command("stats-core")
                worker.join(1)
                self.assertEqual(result.status, "complete")
                self.assertEqual(fw.stats("stats-core", result.raw)["uptime_secs"], 609)
                os.close(master)
                os.close(slave)
                if not attempt:
                    self.assertEqual(radio.command("stats-core").status, "serial_error")
                    self.assertEqual(radio.command("stats-core").status, "serial_backoff")
                    radio.ready_at = 0
            radio.close()


if __name__ == "__main__":
    unittest.main()
