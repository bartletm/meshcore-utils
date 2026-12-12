"""Store and validate the companion collector's sanitized records."""

import json
import math
import uuid

from psycopg.types.json import Jsonb

from .air import INFRASTRUCTURE, KEY, ROLES, parse_advert, radio_params, verified
from .database import authenticate, connect
from .protocol import timestamp

COMMANDS = {"companion-state", "companion-contact", "companion-advert"}


def key(value):
    if not isinstance(value, str) or not KEY.fullmatch(value):
        raise ValueError("invalid public key")
    return value.lower()


def label(value):
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > 200 or "\0" in value:
        raise ValueError("invalid radio label")
    return value


def sample(value):
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value) or not -150 <= value <= 100:
        raise ValueError("invalid signal measurement")
    return value


def store(db, row, raw):
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("invalid companion record")
    command, device, collected = row["command"], row["device_id"], row["collected_at"]
    if command == "companion-state":
        identity = value.get("radio")
        gaps = value["buffer_gaps"]
        if type(value["connected"]) is not bool or type(gaps) is not int or not 0 <= gaps < 2**63:
            raise ValueError("invalid companion state")
        db.execute(
            """INSERT INTO mesh.companion_state VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (device_id) DO UPDATE SET
                 reported_at=excluded.reported_at,host=excluded.host,
                 model=coalesce(excluded.model,companion_state.model),
                 firmware=coalesce(excluded.firmware,companion_state.firmware),
                 name=coalesce(excluded.name,companion_state.name),
                 public_key=coalesce(excluded.public_key,companion_state.public_key),
                 radio=coalesce(excluded.radio,companion_state.radio),
                 connected=excluded.connected,
                 last_rx=greatest(excluded.last_rx,companion_state.last_rx),
                 last_tx_request=greatest(excluded.last_tx_request,companion_state.last_tx_request),
                 buffer_gaps=greatest(excluded.buffer_gaps,companion_state.buffer_gaps)
               WHERE companion_state.reported_at<=excluded.reported_at""",
            (device, collected, label(value["host"]), label(value.get("model")), label(value.get("firmware")),
             label(value.get("name")), key(value["key"]) if value.get("key") else None,
             Jsonb(radio_params(identity)) if identity else None, value["connected"],
             timestamp(value["last_rx"]) if value.get("last_rx") else None,
             timestamp(value["last_tx_request"]) if value.get("last_tx_request") else None, gaps),
        )
        return
    if command == "companion-contact":
        role = ROLES.get(value["type"])
        if role not in INFRASTRUCTURE:
            raise ValueError("contact is outside infrastructure scope")
        advertised = value.get("last_advert")
        if advertised is not None and (type(advertised) is not int or not 0 <= advertised < 2**32):
            raise ValueError("invalid contact timestamp")
        db.execute(
            """INSERT INTO mesh.contact VALUES (%s,%s,%s,%s,%s,%s)
               ON CONFLICT (device_id,public_key) DO UPDATE SET
                  name=excluded.name,role=excluded.role,last_advert=excluded.last_advert,seen_at=excluded.seen_at
               WHERE contact.seen_at<=excluded.seen_at""",
            (device, key(value["key"]), label(value.get("name")), role, advertised, collected),
        )
        return

    packet = parse_advert(bytes.fromhex(value["raw"]))
    if not verified(packet):
        raise ValueError("advertisement signature verification failed")
    receiver = key(value["receiver"])
    db.execute(
        """INSERT INTO mesh.advert_reception VALUES
           (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT DO NOTHING""",
        (row["ingest_id"], device, receiver, collected, packet.key, packet.timestamp, packet.role,
         label(packet.name), packet.lat, packet.lon, packet.route, packet.relayed, packet.hops,
         packet.hash_width, packet.path, sample(value.get("rssi")), sample(value.get("snr")),
         packet.hash, Jsonb(radio_params(value["radio"])), packet.raw),
    )


def sign_work(dsn, collector, token, active, answer=None):
    with connect(dsn) as db:
        identity = authenticate(db, collector, token)
        device = identity["device_id"]
        if not active:
            return {"signature_job": None}
        if answer is not None:
            if not isinstance(answer, dict) or set(answer) != {"id", "signature"}:
                raise ValueError("invalid signature response fields")
            job = uuid.UUID(answer["id"])
            signature = answer["signature"]
            if not isinstance(signature, str) or len(signature) != 128 or not all(c in "0123456789abcdef" for c in signature):
                raise ValueError("invalid signature response")
            db.execute(
                """UPDATE mesh.radio_signature SET signature=%s WHERE id=%s AND device_id=%s
                   AND expires_at>now() AND purpose=ANY(%s) AND signature IS NULL""",
                (signature, job, device, active),
            )
            return {"accepted": str(job)}
        row = db.execute(
            """SELECT id::text,purpose,data FROM mesh.radio_signature
               WHERE device_id=%s AND expires_at>now() AND signature IS NULL AND purpose=ANY(%s)
               ORDER BY expires_at LIMIT 1""",
            (device, active),
        ).fetchone()
        return {"signature_job": row}
