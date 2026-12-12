import base64
import json
import os
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import Mock, patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from meshtelemetry import integrations
from meshtelemetry.air import (jwt_input, map_data, observer_packet, parse_advert,
                               signing_message, verified, verify_signature)
from meshtelemetry.companion_bridge import Bridge
from meshtelemetry.protocol import encode, now

DSN = os.environ.get("MESH_TEST_DSN")
PARAMS = {"freq": 869.618, "cr": 8, "sf": 8, "bw": 62.5}
RX = "ba" * 32


def packet(private, *, coords=True, ts=None, route=b"\x12\x00"):
    key = private.public_key().public_bytes_raw()
    clock = int(ts or time.time()).to_bytes(4, "little")
    fields = bytes([0x92 if coords else 0x82])
    if coords:
        fields += (51500000).to_bytes(4, "little", signed=True)
        fields += (-100000).to_bytes(4, "little", signed=True)
    fields += b"Lab node"
    return route + key + clock + private.sign(key + clock + fields) + fields


class FormatTests(unittest.TestCase):
    def test_packet_signature_path_privacy_and_wire_formats(self):
        raw = packet(Ed25519PrivateKey.generate(), route=b"\x11\x42\xaa\xbb\xcc\xdd")
        advert = parse_advert(raw)
        self.assertTrue(verified(advert))
        self.assertFalse(verified(parse_advert(raw[:-1] + b"X")))
        self.assertEqual((advert.hops, advert.hash_width, advert.path, advert.relayed), (2, 2, "aabbccdd", True))
        self.assertEqual((advert.lat, advert.lon), (51.5, -0.1))
        cfg = integrations.policy({"repeater_keys": [advert.key]})
        self.assertEqual(integrations.active(cfg), [])
        self.assertFalse(integrations.eligible("map", advert, cfg, ({advert.key}, {RX})))
        self.assertFalse(integrations.eligible("letsmesh", advert, cfg, ({advert.key}, {RX})))
        cfg["publish_repeater_location"] = True
        self.assertTrue(integrations.eligible("map", advert, cfg, ({advert.key}, {RX})))
        no_location = parse_advert(packet(Ed25519PrivateKey.generate(), coords=False))
        self.assertFalse(integrations.eligible("map", no_location, cfg, (set(), {RX})))
        self.assertTrue(integrations.eligible("letsmesh", no_location, cfg, (set(), {RX})))
        data = map_data(PARAMS, advert)
        source = Ed25519PrivateKey.generate()
        key = source.public_key().public_bytes_raw().hex()
        digest = signing_message("map", data, key, int(time.time()))
        self.assertTrue(verify_signature(key, source.sign(digest), digest))
        with self.assertRaises(ValueError):
            signing_message("map", '{"links":["meshcore://private"],"params":{}}', key, int(time.time()))
        emitted = observer_packet(advert, {"received_at": now(), "receiver_key": RX, "receiver_name": "Observer",
                                            "rssi": -85, "snr": 3.25})
        self.assertEqual((emitted["packet_type"], emitted["origin_id"], emitted["route"]), ("4", RX.upper(), "F"))
        self.assertNotIn("text", emitted)

    def test_bridge_forwards_rf_packet_without_sdk_signal_prefix(self):
        raw = packet(Ed25519PrivateKey.generate())
        event = {"id": 1, "type": "rx_log_data", "received_at": now().isoformat(),
                 "data": {"payload": {"payload_type": 4, "rssi": -90, "snr": 6,
                                      "raw_hex": "18a6" + raw.hex(), "payload": raw.hex()}}}
        local = Mock()
        local.request.return_value = {"oldest_id": 1, "newest_id": 1, "events": [event]}
        central = Mock()
        with tempfile.TemporaryDirectory() as directory:
            cursor = Path(directory) / "cursor.json"
            Bridge(local, central, cursor, RX, PARAMS).send_events()
            delivery = json.loads(central.upload.call_args.args[0][0])
            payload = json.loads(base64.b64decode(delivery["raw_b64"]))
            self.assertEqual(payload["raw"], raw.hex())
            self.assertEqual(json.loads(cursor.read_text())["after"], 1)

    def test_letsmesh_uses_hex_signature_and_waits_for_connection(self):
        advert = parse_advert(packet(Ed25519PrivateKey.generate(), coords=False))
        row = {"received_at": now(), "receiver_key": RX, "receiver_name": "Observer", "rssi": -85, "snr": 3}
        publisher = integrations.Publisher(integrations.policy({}), threading.Event())
        publisher.sign = Mock(return_value=bytes.fromhex("af" * 64))
        with patch("paho.mqtt.client.Client") as factory:
            client = factory.return_value
            client.connect.side_effect = lambda *args, **kwargs: client.on_connect(
                client, None, None, Mock(is_failure=False), None)
            client.publish.return_value.is_published.return_value = True
            publisher.send(None, "letsmesh", advert, row)
            username, token = client.username_pw_set.call_args.args
            self.assertEqual(username, "v1_" + RX.upper())
            self.assertEqual(token.rsplit(".", 1)[1], "AF" * 64)
            client.ws_set_options.assert_called_once_with(path="/")
            self.assertEqual(client.publish.call_count, 2)

    def test_observer_signature_is_scoped_to_identity_and_audience(self):
        issued = int(time.time())
        data = jwt_input(RX, issued)
        self.assertEqual(signing_message("letsmesh", data, RX, issued), data.encode())
        with self.assertRaises(ValueError):
            signing_message("letsmesh", data, "ac" * 32, issued)
        with self.assertRaises(ValueError):
            signing_message("letsmesh", data, RX, issued + 181)


@unittest.skipUnless(DSN, "set MESH_TEST_DSN to a disposable PostgreSQL database")
class IntegrationQueueTests(unittest.TestCase):
    def test_durable_ingestion_duplicate_delivery_and_isolated_external_failure(self):
        from meshtelemetry.admin import migrate
        from meshtelemetry.companion_data import sign_work
        from meshtelemetry.database import accept, connect, digest_token
        from meshtelemetry.edge import mark, record
        from meshtelemetry.processing import process_one

        node = "companion-" + uuid.uuid4().hex[:12]
        token = uuid.uuid4().hex
        private = Ed25519PrivateKey.generate()
        raw = packet(private)
        advert = parse_advert(raw)
        with connect(DSN) as db:
            migrate(db, False)
            db.execute("INSERT INTO mesh.device(id,display_name,profile) VALUES (%s,%s,'usb-companion')", (node,node))
            db.execute("INSERT INTO mesh.collector(id,device_id,token_sha256) VALUES (%s,%s,%s)",
                       (node,node,digest_token(token)))
        value = {"receiver": RX, "raw": raw.hex(), "radio": PARAMS, "rssi": -80, "snr": 6}
        item = record("companion-advert", encode(value), "complete", mark())
        self.assertEqual(accept(DSN, node, token, [item]), [item["id"]])
        self.assertEqual(accept(DSN, node, token, [item]), [item["id"]])
        while process_one(DSN):
            pass
        cfg = integrations.policy({"map_enabled": True})
        stop = threading.Event()
        publisher = integrations.Publisher(cfg, stop)
        publisher.send = Mock(side_effect=TimeoutError)
        with connect(DSN) as db:
            db.autocommit = True
            obs = db.execute("SELECT public_key FROM mesh.advert_reception WHERE device_id=%s", (node,)).fetchall()
            self.assertEqual(obs, [{"public_key": advert.key}])
            keys = integrations.local_keys(db, cfg)
            integrations.fill_queue(db, "map", cfg, keys)
            integrations.fill_queue(db, "map", cfg, keys)
            publisher.dispatch(db, "map", keys)
            jobs = db.execute("SELECT attempts,sent_at FROM mesh.integration_delivery WHERE device_id=%s", (node,)).fetchall()
            self.assertEqual(jobs, [{"attempts": 1, "sent_at": None}])
            self.assertTrue(integrations.preview(db, cfg, "map", advert.key)["eligible"])
            job = uuid.uuid4()
            unsigned = map_data(PARAMS, advert)
            db.execute("INSERT INTO mesh.radio_signature VALUES (%s,%s,'map',%s,now()+interval '1 minute',NULL)",
                       (job, node, unsigned))
            self.assertIsNone(sign_work(DSN, node, token, [])["signature_job"])
            self.assertIsNone(sign_work(DSN, node, token, ["letsmesh"])["signature_job"])
            self.assertEqual(sign_work(DSN, node, token, ["map"])["signature_job"]["id"], str(job))
            signature = private.sign(signing_message("map", unsigned, advert.key, int(time.time()))).hex()
            sign_work(DSN, node, token, ["map"], {"id": str(job), "signature": signature})
            self.assertEqual(db.execute("SELECT signature FROM mesh.radio_signature WHERE id=%s",
                                        (job,)).fetchone()["signature"], signature)
