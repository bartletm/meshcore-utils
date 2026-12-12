"""Queue authenticated repeater position requests and read their results."""

import gzip
import json
import uuid

from psycopg.types.json import Jsonb

from .database import DeliveryConflict, connect
from .protocol import ID
from .repeater_settings import POSITION_COMMAND, validate_position


def describe(row):
    response = {
        "id": str(row["id"]), "collector": row["collector_id"],
        "created_at": row["created_at"].isoformat(), "expires_at": row["expires_at"].isoformat(),
        "status": row["status"] or ("expired" if row["expired"] else "pending"),
    }
    if row["raw_gzip"] is not None and row["status"] in {"complete", "rejected"}:
        response["result"] = json.loads(gzip.decompress(row["raw_gzip"]))
    return response


def submit(dsn, body):
    if not isinstance(body, dict) or set(body) - {"id", "collector", "position"}:
        raise ValueError("invalid position request")
    collector = body.get("collector", "")
    if not isinstance(collector, str) or not ID.fullmatch(collector):
        raise ValueError("invalid collector")
    request = validate_position(body.get("position", {}))
    job_id = uuid.UUID(body["id"]) if "id" in body else uuid.uuid4()
    with connect(dsn) as db:
        device = db.execute(
            """SELECT d.profile,c.repeater_position_at>now()-interval '2 minutes' AS capable
               FROM mesh.collector c JOIN mesh.device d ON d.id=c.device_id
               WHERE c.id=%s AND c.enabled FOR UPDATE OF c""", (collector,),
        ).fetchone()
        if device is None or device["profile"] != "repeater-a292187":
            return 404, {"error": "no supported repeater collector"}
        previous = db.execute(
            "SELECT *,expires_at<=now() AS expired FROM mesh.diagnostic WHERE id=%s", (job_id,),
        ).fetchone()
        if previous:
            if (previous["collector_id"], previous["command"], previous["request"]) != (
                    collector, POSITION_COMMAND, request):
                raise DeliveryConflict()
            return 200, describe(previous)
        if not device["capable"]:
            return 409, {"error": "collector has not checked in with repeater position support"}
        active = db.execute(
            """SELECT 1 FROM mesh.diagnostic WHERE collector_id=%s AND command=%s
               AND completed_at IS NULL AND expires_at>now() LIMIT 1""", (collector, POSITION_COMMAND),
        ).fetchone()
        if active:
            return 409, {"error": "a position request is already pending for this collector"}
        stored = db.execute(
            """INSERT INTO mesh.diagnostic(id,collector_id,command,expires_at,request)
               VALUES (%s,%s,%s,now()+interval '5 minutes',%s)
               ON CONFLICT DO NOTHING RETURNING *,false AS expired""",
            (job_id, collector, POSITION_COMMAND, Jsonb(request)),
        ).fetchone()
        if stored is None:
            raise DeliveryConflict()
        return 202, describe(stored)


def status(dsn, job_id):
    with connect(dsn) as db:
        row = db.execute(
            "SELECT *,expires_at<=now() AS expired FROM mesh.diagnostic WHERE id=%s AND command=%s",
            (uuid.UUID(job_id), POSITION_COMMAND),
        ).fetchone()
    if row is None:
        return 404, {"error": "position request not found"}
    return 200, describe(row)
