import os
import unittest
import uuid
from types import SimpleNamespace

from meshtelemetry.repeater_settings import POSITION_COMMAND, apply_position, validate_position

DSN = os.environ.get("MESH_TEST_DSN")


class Radio:
    def __init__(self, fail_longitude=False, policy="prefs"):
        self.coordinates = {"lat": "51.3", "lon": "-0.25"}
        self.fail_longitude = fail_longitude
        self.policy = policy
        self.advertisements = 0

    def close(self):
        pass

    def settings_command(self, name):
        if name.startswith("get "):
            reply = self.coordinates[name.split()[1]]
        elif name == "gps advert":
            reply = self.policy
        elif name == "advert.zerohop":
            self.advertisements += 1
            reply = "OK"
        else:
            _, axis, coordinate = name.split()
            if axis == "lon" and self.fail_longitude:
                self.fail_longitude = False
                return SimpleNamespace(raw=b"", status="timeout")
            self.coordinates[axis] = coordinate
            reply = "OK"
        return SimpleNamespace(raw=f"{name}\r\n -> {reply}\r\n".encode(), status="complete")


class RepeaterSettingsTests(unittest.TestCase):
    desired = {"latitude": 51.31, "longitude": -0.26, "advertise": True}

    def test_write_verifies_both_values_before_advert(self):
        radio = Radio()
        status, result = apply_position(radio, self.desired)
        self.assertEqual(status, "complete")
        self.assertEqual((result["latitude"], result["longitude"]), (51.31, -0.26))
        self.assertTrue(result["advertisement_requested"])
        self.assertEqual(radio.advertisements, 1)

    def test_failed_second_write_rolls_back_and_never_advertises(self):
        radio = Radio(fail_longitude=True)
        status, result = apply_position(radio, self.desired)
        self.assertEqual(status, "rejected")
        self.assertIn("original values were restored", result["error"])
        self.assertEqual((float(radio.coordinates["lat"]), float(radio.coordinates["lon"])), (51.3, -0.25))
        self.assertEqual(radio.advertisements, 0)

    def test_rejects_other_advertisement_sources_and_invalid_coordinates(self):
        radio = Radio(policy="share")
        status, _ = apply_position(radio, self.desired)
        self.assertEqual(status, "rejected")
        self.assertEqual(radio.coordinates["lat"], "51.3")
        self.assertEqual(radio.advertisements, 0)
        for change in ({"latitude": 91}, {"latitude": 51.1234567}, {"longitude": float("nan")},
                       {"latitude": 10**500}, {"advertise": 1}):
            with self.assertRaises(ValueError):
                validate_position({**self.desired, **change})


@unittest.skipUnless(DSN, "set MESH_TEST_DSN to a disposable PostgreSQL database")
class PositionQueueTests(unittest.TestCase):
    def test_only_compatible_collector_gets_job_and_result_survives_retry(self):
        from meshtelemetry.admin import migrate
        from meshtelemetry.database import DeliveryConflict, accept, connect, digest_token, work
        from meshtelemetry.edge import mark, record
        from meshtelemetry.processing import process_one
        from meshtelemetry.protocol import encode
        from meshtelemetry.repeater_control import status, submit
        from meshtelemetry.server import Handler

        collector = "position-test-" + uuid.uuid4().hex[:8]
        token = uuid.uuid4().hex
        operator = uuid.uuid4().hex.encode()
        with connect(DSN) as db:
            migrate(db, False)
            db.execute("INSERT INTO mesh.device(id,display_name) VALUES (%s,%s)", (collector, collector))
            db.execute("INSERT INTO mesh.collector(id,device_id,token_sha256) VALUES (%s,%s,%s)",
                       (collector, collector, digest_token(token)))
        handler = Handler.__new__(Handler)
        handler.server = SimpleNamespace(dsn=DSN, repeater_control_token=operator)
        handler.path = "/v1/repeater-settings"
        handler.command = "POST"
        handler.headers = {"Authorization": "Bearer " + token}
        self.assertEqual(handler.dispatch()[0], 401)
        handler.headers = {"Authorization": "Bearer " + operator.decode()}
        body = {"id": str(uuid.uuid4()), "collector": collector, "position": {
            "latitude": 51.31, "longitude": -0.26,
        }}
        handler.body = lambda: body
        self.assertEqual(handler.dispatch()[0], 409)
        self.assertIsNone(work(DSN, collector, token, True)["job"])
        self.assertEqual(handler.dispatch()[0], 202)
        self.assertEqual(submit(DSN, body)[0], 200)
        with self.assertRaises(DeliveryConflict):
            submit(DSN, {**body, "position": {}})
        self.assertIsNone(work(DSN, collector, token)["job"])
        job = work(DSN, collector, token, True)["job"]
        self.assertEqual(job["id"], body["id"])
        self.assertEqual(job["request"]["latitude"], 51.31)
        radio_status, result = apply_position(Radio(), job["request"])
        delivery = record(POSITION_COMMAND, encode(result), radio_status, mark(), job["id"])
        self.assertEqual(accept(DSN, collector, token, [delivery]), [job["id"]])
        self.assertEqual(accept(DSN, collector, token, [delivery]), [job["id"]])
        self.assertIsNone(work(DSN, collector, token, True)["job"])
        while process_one(DSN):
            pass
        self.assertEqual(status(DSN, job["id"])[1]["result"], result)
