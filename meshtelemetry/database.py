"""PostgreSQL connection, durable acceptance and collector work assignment."""

import base64
import gzip
import hashlib
import hmac
import json
import os
import uuid
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from .protocol import COMMANDS, LOG_ROTATION, MAX_CAPTURE, MAX_RECORDS, intervals, timestamp
from .repeater_settings import POSITION_COMMAND

COMPANION_COMMANDS = ("companion-state", "companion-contact", "companion-advert")

STATUSES = {"complete", "serial_error", "serial_backoff", "rejected", "malformed", "timeout", "oversize"}


class AuthError(Exception):
    pass


class DeliveryConflict(Exception):
    pass


def credentials(name, fallback=None):
    credential_dir = os.environ.get("CREDENTIALS_DIRECTORY")
    if credential_dir and (Path(credential_dir) / name).is_file():
        return (Path(credential_dir) / name).read_text().strip()
    if fallback:
        return Path(fallback).read_text().strip()
    raise ValueError(f"missing credential {name}")


def connect(dsn):
    return psycopg.connect(
        dsn, row_factory=dict_row, connect_timeout=4,
        options="-c timezone=UTC -c statement_timeout=30000 -c lock_timeout=4000",
    )


def digest_token(token):
    return hashlib.sha256(token.encode()).digest()


def authenticate(db, collector, token, locked=False):
    suffix = " FOR UPDATE" if locked else ""
    row = db.execute(
        "SELECT device_id, token_sha256, settings FROM mesh.collector WHERE id=%s AND enabled" + suffix,
        (collector,),
    ).fetchone()
    digest = bytes(row["token_sha256"]) if row else bytes(32)
    if not hmac.compare_digest(digest, digest_token(token)) or row is None:
        raise AuthError()
    return row


def validate(item, profile=None):
    if not isinstance(item, dict) or set(item) != {
        "id", "command", "started_at", "collected_at", "duration_ms", "status", "raw_b64",
    }:
        raise ValueError("invalid record fields")
    delivery = uuid.UUID(item["id"])
    command, status = item["command"], item["status"]
    allowed = COMPANION_COMMANDS if profile == "usb-companion" else (*COMMANDS, "get pub.key")
    if profile == "repeater-a292187":
        allowed = (*allowed, POSITION_COMMAND, LOG_ROTATION, "discovery")
    if command not in allowed or status not in STATUSES:
        raise ValueError("invalid command or status")
    started, collected = timestamp(item["started_at"]), timestamp(item["collected_at"])
    duration = item["duration_ms"]
    if type(duration) is not int or not 0 <= duration <= 900000:
        raise ValueError("invalid duration")
    raw = base64.b64decode(item["raw_b64"], validate=True)
    if len(raw) > (4096 if profile == "usb-companion" or command in {POSITION_COMMAND, LOG_ROTATION} else MAX_CAPTURE):
        raise ValueError("raw response exceeds size limit")
    digest = hashlib.sha256(json.dumps(item, sort_keys=True, separators=(",", ":")).encode()).digest()
    return delivery, command, started, collected, duration, status, raw, digest


def accept(dsn, collector, token, records):
    if not isinstance(records, list) or not 1 <= len(records) <= MAX_RECORDS:
        raise ValueError("invalid batch size")
    with connect(dsn) as db:
        identity = authenticate(db, collector, token, locked=True)
        profile = db.execute("SELECT profile FROM mesh.device WHERE id=%s",
                             (identity["device_id"],)).fetchone()["profile"]
        validated = [validate(record, profile) for record in records]
        ids = [str(row[0]) for row in validated]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate ID in batch")
        db.execute("SET LOCAL synchronous_commit = on")
        for delivery, command, started, collected, duration, status, raw, digest in validated:
            inserted = db.execute(
                """INSERT INTO mesh.receipt(collector_id,delivery_id,digest) VALUES (%s,%s,%s)
                   ON CONFLICT DO NOTHING RETURNING delivery_id""",
                (collector, delivery, digest),
            ).fetchone()
            if inserted:
                db.execute(
                    """INSERT INTO mesh.raw_response
                       (collector_id,delivery_id,device_id,command,started_at,collected_at,
                        duration_ms,status,raw_gzip,raw_bytes)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (collector, delivery, identity["device_id"], command, started, collected,
                     duration, status, gzip.compress(raw, compresslevel=3, mtime=0), len(raw)),
                )
            else:
                row = db.execute(
                    "SELECT digest FROM mesh.receipt WHERE collector_id=%s AND delivery_id=%s",
                    (collector, delivery),
                ).fetchone()
                if not hmac.compare_digest(bytes(row["digest"]), digest):
                    raise DeliveryConflict()
        db.execute("UPDATE mesh.collector SET last_contact=clock_timestamp() WHERE id=%s", (collector,))
    return ids


def work(dsn, collector, token, repeater_position=False, discovery=False):
    with connect(dsn) as db:
        identity = authenticate(db, collector, token, locked=True)
        db.execute("""UPDATE mesh.collector SET last_contact=clock_timestamp(),
                      repeater_position_at=CASE WHEN %s THEN clock_timestamp() END WHERE id=%s""",
                   (repeater_position, collector))
        job = db.execute(
            """SELECT id,command,expires_at,request FROM mesh.diagnostic d
               WHERE collector_id=%s AND completed_at IS NULL AND expires_at>now()
                 AND (command<>%s OR %s)
                 AND NOT EXISTS (
                   SELECT 1 FROM mesh.receipt r WHERE r.collector_id=d.collector_id AND r.delivery_id=d.id)
               ORDER BY created_at LIMIT 1""",
            (collector, POSITION_COMMAND, repeater_position),
        ).fetchone()
        if discovery and not job:
            from .discovery import grant
            from datetime import timedelta
            request = grant(db, collector, identity["device_id"])
            if request:
                job = {"command": "discovery", "request": request, "id": request["id"],
                       "expires_at": timestamp(request["issued"]) + timedelta(seconds=20)}
    if job:
        job = {**job, "id": str(job["id"]), "expires_at": job["expires_at"].isoformat()}
    validated = intervals(identity["settings"])
    return {"intervals": {key: validated[key] for key in identity["settings"] if key in validated}, "job": job}
