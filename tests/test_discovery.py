import os
import unittest
from datetime import timedelta
from types import SimpleNamespace

from meshtelemetry.discovery_edge import airtime_ms, check_budget
from meshtelemetry.protocol import now


class DiscoveryTests(unittest.TestCase):
    def test_airtime_and_fail_closed_limits(self):
        preset = "869.6179809,62.5,8,8"
        cost = airtime_ms(12, preset)
        self.assertAlmostEqual(cost, 312.32)
        self.assertAlmostEqual(airtime_ms(40, preset), 541.696)
        stamp = now()
        grant = {"tx_start": 100, "tx_latest": 330, "sample_at": (stamp-timedelta(seconds=65)).isoformat(),
                 "boot": stamp.timestamp()-4000}
        core = {"uptime_secs": 4000, "queue_len": 0}
        stats = {"tx_air_secs": 332}
        check_budget(grant, core, stats, 10, cost, stamp)
        for used, limit, uptime in [(389,10,4000), (332,5,4000), (329,10,4000), (332,10,30)]:
            with self.assertRaises(ValueError):
                check_budget(grant, dict(core, uptime_secs=uptime), {"tx_air_secs": used}, limit, cost, stamp)

    @unittest.skipUnless(os.getenv("MESH_TEST_DSN"), "requires disposable database")
    def test_grant_consumption_and_coverage(self):
        from meshtelemetry.admin import migrate
        from meshtelemetry.database import connect
        from meshtelemetry.discovery import configure, grant, finish
        with connect(os.environ["MESH_TEST_DSN"]) as db:
            migrate(db, False)
            for device in ("garage1","garage2"):
                db.execute("INSERT INTO mesh.device(id,display_name) VALUES (%s,%s)", (device,device))
                db.execute("INSERT INTO mesh.collector(id,device_id,token_sha256) VALUES (%s,%s,'')", (device,device))
            db.execute("""INSERT INTO mesh.stat(device_id,command,time,ingest_id,epoch,value,delta,since)
                SELECT 'garage1','stats-radio',now()-i*interval '30 seconds',i,0,
                    jsonb_build_object('tx_air_secs',500-i),'{"tx_air_secs":1}',now()-(i+1)*interval '30 seconds'
                FROM generate_series(0,121) i""")
            db.execute("""INSERT INTO mesh.stat(device_id,command,time,ingest_id,epoch,value)
                          VALUES ('garage1','stats-core',now(),1000,0,'{"uptime_secs":4000}')""")
            configure(db, SimpleNamespace(operation="once", collectors=["garage1","garage2"]))
            request = grant(db,"garage1","garage1")
            self.assertEqual(request["tx_start"],380)
            self.assertIsNone(grant(db,"garage2","garage2"))
            self.assertIsNone(grant(db,"garage1","garage1"))
            cycle = db.execute("""UPDATE mesh.discovery SET requested_at=now(),baseline_at=now()-interval '1 second'
                                  WHERE id=%s RETURNING *""", (request["id"],)).fetchone()
            db.execute("""INSERT INTO mesh.neighbor_observation
                SELECT 'garage1','AABBCCDD',now()+i*interval '1 second',i,now()+interval '1 second',i-1,-3
                FROM generate_series(5,60,5) i""")
            db.execute("""INSERT INTO mesh.neighbor_scan SELECT 'garage1',now()+i*interval '1 second',i,1
                          FROM generate_series(5,60,5) i""")
            self.assertEqual(db.execute("SELECT count(*) AS n FROM mesh.neighbor_history WHERE device_id='garage1'").fetchone()["n"],1)
            finish(db,cycle,cycle["requested_at"]+timedelta(seconds=61),{"continuous":True})
            result = db.execute("SELECT eligible,tx_observed FROM mesh.discovery WHERE id=%s",(request["id"],)).fetchone()
            self.assertEqual(result, {"eligible":False,"tx_observed":None})
            db.rollback()

    @unittest.skipUnless(os.getenv("MESH_TEST_DSN"), "requires disposable database")
    def test_absent_collector_and_diagnostic_expiry(self):
        from meshtelemetry.admin import migrate
        from meshtelemetry.database import connect
        from meshtelemetry.discovery import configure, expire_unclaimed
        with connect(os.environ["MESH_TEST_DSN"]) as db:
            migrate(db, False)
            db.execute("UPDATE mesh.discovery_schedule SET collectors=ARRAY['garage']")
            args = SimpleNamespace(operation="diagnostic", interval=10, duration=120, collectors=None)
            result = configure(db, args)
            self.assertEqual(result["interval_minutes"], 10)
            self.assertEqual(result["diagnostic_until"]-result["next_due"], timedelta(minutes=110))
            db.execute("""UPDATE mesh.discovery_schedule SET next_due=now()-interval '2 minutes',
                          diagnostic_until=now()-interval '3 minutes'""")
            expire_unclaimed(db)
            expire_unclaimed(db)
            health = db.execute("SELECT *,now() AS stamp FROM mesh.discovery_health").fetchone()
            self.assertEqual(health["interval_minutes"], 30)
            self.assertTrue(1680 <= (health["next_due"]-health["stamp"]).total_seconds() <= 1920)
            rows = db.execute("SELECT status,eligible FROM mesh.discovery WHERE device_id IS NULL").fetchall()
            self.assertEqual(rows, [{"status":"skipped","eligible":False}])
            db.rollback()
