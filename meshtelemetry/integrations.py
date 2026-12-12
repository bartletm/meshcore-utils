"""Central publication queues, payload previews and public read-only checks."""

import json
import logging
import re
import ssl
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import timedelta
from pathlib import Path

import psycopg

from .air import (BROKER, INFRASTRUCTURE, KEY, MAP_URL, compact, jwt_input, map_data,
                  observer_packet, parse_advert, signing_message, verified, verify_signature)
from .database import connect
from .protocol import event, now, timestamp

SERVICES = ("map", "letsmesh")
MAP_INDEX = "https://map.meshcore.io/api/v1/nodes?short=1"
LETSCHECK = "https://api.letsmesh.net/api/packets?region={}&limit=100"
MAX_QUEUE = 1000


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def policy(config):
    cfg = {
        "map_enabled": False, "letsmesh_enabled": False,
        "publish_repeater_location": False, "publish_observer_location": False,
        "public_read_checks": False, "region": "LON", "repeater_keys": [],
        "observer_public_location": None, "owner_email_file": None, "owner_key": None,
    }
    if set(config) - cfg.keys():
        raise ValueError("unknown integration setting")
    cfg.update(config)
    for field in ("map_enabled", "letsmesh_enabled", "publish_repeater_location",
                  "publish_observer_location", "public_read_checks"):
        if type(cfg[field]) is not bool:
            raise ValueError(f"{field} must be boolean")
    if not re.fullmatch(r"[A-Z]{3}", cfg["region"]):
        raise ValueError("region must be a three-letter uppercase IATA code")
    if (not isinstance(cfg["repeater_keys"], list)
            or not all(isinstance(key, str) and KEY.fullmatch(key) for key in cfg["repeater_keys"])):
        raise ValueError("repeater_keys must contain full public keys")
    cfg["repeater_keys"] = [key.lower() for key in cfg["repeater_keys"]]
    location = cfg["observer_public_location"]
    if location is not None and (
        not isinstance(location, list) or len(location) != 2
        or not all(type(v) in (int, float) and -limit <= v <= limit
                   for v, limit in zip(location, (90, 180)))
    ):
        raise ValueError("observer_public_location must be [latitude, longitude]")
    if cfg["publish_observer_location"] and location is None:
        raise ValueError("observer location publication needs explicit public coordinates")
    if cfg["owner_email_file"] is not None and (
            not isinstance(cfg["owner_email_file"], str) or not Path(cfg["owner_email_file"]).is_absolute()
    ):
        raise ValueError("owner_email_file must be an absolute path")
    if cfg["owner_key"] and (not isinstance(cfg["owner_key"], str) or not KEY.fullmatch(cfg["owner_key"])):
        raise ValueError("invalid owner public key")
    return cfg


def active(cfg):
    return [service for service in SERVICES if cfg[service + "_enabled"]]


def local_keys(db, cfg):
    rows = db.execute("SELECT role,public_key FROM mesh.radio_dashboard WHERE public_key IS NOT NULL").fetchall()
    repeaters = set(cfg["repeater_keys"])
    observers = set()
    for row in rows:
        (observers if row["role"] == "companion" else repeaters).add(row["public_key"])
    return repeaters, observers


def eligible(service, advert, cfg, keys):
    repeaters, observers = keys
    if service == "map" and (advert.role not in INFRASTRUCTURE or advert.lat is None):
        return False
    if advert.lat is not None:
        if advert.key in repeaters and not cfg["publish_repeater_location"]:
            return False
        if advert.key in observers and not cfg["publish_observer_location"]:
            return False
    return True


def map_request(advert, row, signature):
    return compact({"data": map_data(row["radio"], advert), "signature": signature.hex(),
                    "publicKey": row["receiver_key"]})


def observer_status(row, cfg):
    status = {"origin": row["receiver_name"], "origin_id": row["receiver_key"].upper(),
              "timestamp": now().isoformat(), "status": "online"}
    if cfg["publish_observer_location"]:
        status["latitude"], status["longitude"] = cfg["observer_public_location"]
    return status


def topic(cfg, key, leaf):
    return f"meshcore/{cfg['region']}/{key.upper()}/{leaf}"


def preview(db, cfg, service, key=None):
    row = db.execute(
        """SELECT a.*, coalesce(s.name,d.display_name) AS receiver_name
           FROM mesh.advert_reception a JOIN mesh.device d ON d.id=a.device_id
           LEFT JOIN mesh.companion_state s ON s.device_id=a.device_id
           WHERE (%s::text IS NULL OR a.public_key=%s)
           ORDER BY a.received_at DESC LIMIT 1""", (key, key),
    ).fetchone()
    result = {"service": service, "enabled": service in active(cfg),
              "destination": MAP_URL if service == "map" else f"wss://{BROKER}:443/",
              "publish_repeater_location": cfg["publish_repeater_location"],
              "publish_observer_location": cfg["publish_observer_location"]}
    if service == "letsmesh":
        result.update(region=cfg["region"], owner_email_configured=bool(cfg["owner_email_file"]),
                      owner_key_configured=bool(cfg["owner_key"]))
    if row:
        advert = parse_advert(row["raw"])
        allowed = eligible(service, advert, cfg, local_keys(db, cfg))
        result.update(public_key=advert.key, name=advert.name, signed_advert_contains_location=advert.lat is not None,
                      eligible=allowed, advertised_location=[advert.lat, advert.lon]
                      if allowed and advert.lat is not None else None)
        if service == "map" and advert.lat is None:
            result["eligibility_reason"] = "The map requires coordinates in the signed advertisement."
        if allowed and service == "map":
            result["unsigned_payload"] = json.loads(map_data(row["radio"], advert))
            result["signer_public_key"] = row["receiver_key"]
        elif allowed:
            result.update(topic=topic(cfg, row["receiver_key"], "packets"), payload=observer_packet(advert, row),
                          status_topic=topic(cfg, row["receiver_key"], "status"), status=observer_status(row, cfg))
    return result


class PublicAPI:
    def __init__(self):
        self.http = urllib.request.build_opener(NoRedirect(),
                     urllib.request.HTTPSHandler(context=ssl.create_default_context()))

    def json(self, url, body=None, max_bytes=2 * 1024**2):
        headers = {"Accept": "application/json", "User-Agent": "MeshTelemetry/1"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, body, headers)
        with self.http.open(request, timeout=20) as response:
            raw = response.read(max_bytes + 1)
        if len(raw) > max_bytes:
            raise ValueError("external response exceeds limit")
        return json.loads(raw)

    def upload(self, payload):
        response = self.json(MAP_URL, payload, max_bytes=16384)
        if (not isinstance(response, dict) or response.get("error") or response.get("errors")
                or response.get("success") is False or response.get("ok") is False
                or str(response.get("status", "")).lower() in {"error", "failed", "failure"}):
            raise DeliveryError("Map rejected the signed advertisement")


def fill_queue(db, service, cfg, keys):
    limit = db.execute("SELECT count(*) AS n FROM mesh.integration_delivery WHERE service=%s AND sent_at IS NULL",
                       (service,)).fetchone()["n"]
    if limit >= MAX_QUEUE:
        return
    # Advert-only observer reports stay useful for a day. Map refreshes have a
    # longer expiry and use the latest eligible advert per node and signing radio.
    window = timedelta(days=7 if service == "map" else 1)
    protected = ([] if cfg["publish_repeater_location"] else sorted(keys[0])) + (
        [] if cfg["publish_observer_location"] else sorted(keys[1]))
    rows = db.execute(
        """SELECT a.ingest_id,a.device_id,a.public_key,a.advert_time,a.received_at
           FROM mesh.advert_reception a
           WHERE a.received_at > now()-%s
             AND (a.latitude IS NULL OR NOT (a.public_key=ANY(%s)))
             AND (%s <> 'map' OR (a.latitude IS NOT NULL AND a.role IN ('repeater','room','sensor')
                 AND NOT EXISTS (SELECT 1 FROM mesh.integration_delivery q WHERE q.service='map'
                                 AND q.public_key=a.public_key AND q.advert_time+3600>a.advert_time
                                 AND (q.sent_at IS NOT NULL OR q.expires_at>now()))
                 AND NOT EXISTS (SELECT 1 FROM mesh.advert_reception newer
                                 WHERE newer.public_key=a.public_key AND newer.received_at>now()-%s
                                   AND newer.latitude IS NOT NULL AND NOT (newer.public_key=ANY(%s))
                                   AND (newer.advert_time,newer.ingest_id)>(a.advert_time,a.ingest_id))))
             AND (%s <> 'letsmesh' OR NOT EXISTS (
                 SELECT 1 FROM mesh.integration_delivery q WHERE q.service='letsmesh'
                      AND q.dedup=(a.receiver_key||':'||a.packet_hash)))
           ORDER BY a.received_at ASC LIMIT %s""",
        (window, protected, service, window, protected, service, MAX_QUEUE - limit),
    ).fetchall()
    for row in rows:
        if service == "map":
            dedup = f"{row['public_key']}:{row['advert_time']}"
        else:
            packet = db.execute("SELECT receiver_key,packet_hash FROM mesh.advert_reception WHERE ingest_id=%s",
                                (row["ingest_id"],)).fetchone()
            dedup = f"{packet['receiver_key']}:{packet['packet_hash']}"
        db.execute(
            """INSERT INTO mesh.integration_delivery(id,service,ingest_id,device_id,public_key,advert_time,dedup,expires_at)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (uuid.uuid4(), service, row["ingest_id"], row["device_id"], row["public_key"], row["advert_time"],
             dedup, row["received_at"] + window),
        )


def receive_public(db, api, cfg, service, keys):
    repeaters, observers = keys
    if service == "map":
        result = api.json(MAP_INDEX, max_bytes=96 * 1024**2)
        if not isinstance(result, list) or not result or not all(
            isinstance(node, dict) and KEY.fullmatch(node.get("public_key") or "") for node in result
        ):
            raise ValueError("unexpected map index format")
        known = {node["public_key"].lower() for node in result}
        for public_key in repeaters:
            db.execute("""INSERT INTO mesh.map_registration VALUES (%s,now(),%s)
                          ON CONFLICT (public_key) DO UPDATE SET checked_at=now(),present=excluded.present""",
                       (public_key, public_key in known))
        return
    packets = api.json(LETSCHECK.format(cfg["region"]))
    rows = packets if isinstance(packets, list) else packets.get("packets")
    if not isinstance(rows, list):
        raise ValueError("unexpected analyzer format")
    for row in rows:
        if not isinstance(row, dict):
            continue
        try:
            origin = row.get("origin_id") or row.get("originId")
            if not isinstance(origin, str) or not KEY.fullmatch(origin):
                continue
            origin = origin.lower()
            if origin in repeaters or origin in observers:
                continue
            raw = row["raw"]
            if not isinstance(raw, str) or len(raw) > 510:
                continue
            advert = parse_advert(bytes.fromhex(raw))
            if advert.key not in repeaters or not verified(advert):
                continue
            heard = timestamp(row["timestamp"])
        except (KeyError, ValueError, TypeError):
            continue
        db.execute(
            """INSERT INTO mesh.external_observation VALUES (%s,%s,%s,%s,%s)
               ON CONFLICT DO NOTHING""",
            (origin, advert.hash, advert.key, heard, cfg["region"]),
        )


class DeliveryError(RuntimeError):
    """A publication error with a message safe to show on the dashboard."""


def safe_error(error):
    if isinstance(error, DeliveryError):
        return str(error)
    status = getattr(error, "code", None)
    if isinstance(status, int):
        return f"HTTP {status}"
    return type(error).__name__


class Publisher:
    def __init__(self, cfg, stop):
        self.cfg = cfg
        self.stop = stop
        self.api = PublicAPI()
        self.tokens = {}

    def sign(self, db, row, purpose, data):
        message = signing_message(purpose, data, row["receiver_key"], int(time.time()))
        job = uuid.uuid4()
        db.execute("INSERT INTO mesh.radio_signature VALUES (%s,%s,%s,%s,now()+interval '60 seconds',NULL)",
                   (job, row["device_id"], purpose, data))
        try:
            expires = time.monotonic() + 45
            while time.monotonic() < expires and not self.stop.wait(0.5):
                result = db.execute("SELECT signature FROM mesh.radio_signature WHERE id=%s", (job,)).fetchone()
                if result and result["signature"]:
                    signature = bytes.fromhex(result["signature"])
                    if not verify_signature(row["receiver_key"], signature, message):
                        raise ValueError("host signature verification failed")
                    return signature
            raise TimeoutError("companion signer unavailable")
        finally:
            db.execute("DELETE FROM mesh.radio_signature WHERE id=%s", (job,))

    def send(self, db, service, advert, row):
        if service == "map":
            signature = self.sign(db, row, "map", map_data(row["radio"], advert))
            if not self.stop.is_set():
                self.api.upload(map_request(advert, row, signature))
            return
        import paho.mqtt.client as mqtt

        key = row["receiver_key"]
        token, renewal = self.tokens.get(key, ("", 0))
        if time.monotonic() >= renewal:
            email_file = self.cfg["owner_email_file"]
            email = Path(email_file).read_text().strip() if email_file else None
            data = jwt_input(key, int(time.time()), email, self.cfg["owner_key"])
            token = data + "." + self.sign(db, row, "letsmesh", data).hex().upper()
            self.tokens[key] = (token, time.monotonic() + 3000)
        if self.stop.is_set():
            return
        receiver = key.upper()
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="meshcore_" + receiver[:14],
                             transport="websockets", reconnect_on_failure=False)
        ready = threading.Event()
        rejection = None

        def on_connect(_client, _userdata, _flags, reason, _properties):
            nonlocal rejection
            if reason.is_failure:
                rejection = str(reason)
            ready.set()

        client.on_connect = on_connect
        client.ws_set_options(path="/")
        client.tls_set_context(ssl.create_default_context())
        client.username_pw_set("v1_" + receiver, token)
        client.connect_timeout = 12
        client.connect(BROKER, 443, keepalive=60)
        client.loop_start()
        try:
            if not ready.wait(12):
                raise DeliveryError("LetsMesh did not acknowledge the connection")
            if rejection is not None:
                self.tokens.pop(key, None)
                raise DeliveryError(f"LetsMesh rejected the connection ({rejection})")
            for leaf, payload in (("status", observer_status(row, self.cfg)), ("packets", observer_packet(advert, row))):
                info = client.publish(topic(self.cfg, key, leaf), compact(payload), qos=1)
                info.wait_for_publish(timeout=12)
                if not info.is_published():
                    raise DeliveryError(f"LetsMesh did not acknowledge the {leaf} message")
        finally:
            client.disconnect()
            client.loop_stop()

    def dispatch(self, db, service, keys):
        row = db.execute(
            """SELECT a.*,q.id AS job,q.attempts,coalesce(s.name,d.display_name) AS receiver_name
               FROM mesh.integration_delivery q
               JOIN mesh.advert_reception a ON a.ingest_id=q.ingest_id
               JOIN mesh.device d ON d.id=a.device_id
               LEFT JOIN mesh.companion_state s ON s.device_id=a.device_id
               WHERE q.service=%s AND q.sent_at IS NULL AND q.due_at<=now() AND q.expires_at>now()
               ORDER BY q.due_at LIMIT 1""", (service,),
        ).fetchone()
        if row is None:
            return
        advert = parse_advert(row["raw"])
        stale = service == "map" and db.execute(
            """SELECT 1 FROM mesh.integration_delivery WHERE service='map' AND public_key=%s
               AND sent_at IS NOT NULL AND advert_time+3600>%s LIMIT 1""",
            (advert.key, advert.timestamp),
        ).fetchone() is not None
        if stale or not eligible(service, advert, self.cfg, keys):
            db.execute("DELETE FROM mesh.integration_delivery WHERE id=%s", (row["job"],))
            return
        try:
            self.send(db, service, advert, row)
        except (OSError, RuntimeError, ValueError) as error:
            with db.transaction():
                db.execute("""UPDATE mesh.integration_delivery SET attempts=attempts+1,
                              due_at=now()+(%s * interval '1 second') WHERE id=%s""",
                           (min(3600, 30 * 2 ** min(8, row["attempts"])), row["job"]))
                db.execute("""UPDATE mesh.integration_state SET failures=failures+1,last_error=%s
                              WHERE service=%s""", (safe_error(error), service))
            return
        if not self.stop.is_set():
            with db.transaction():
                db.execute("UPDATE mesh.integration_delivery SET sent_at=now() WHERE id=%s", (row["job"],))
                db.execute("UPDATE mesh.integration_state SET last_success=now(),last_error=NULL WHERE service=%s",
                           (service,))


def run(dsn, cfg, stop):
    publisher = Publisher(cfg, stop)
    enabled = active(cfg)
    next_read = {service: 0 for service in SERVICES}
    next_fill = 0
    while not stop.is_set():
        try:
            with connect(dsn) as db:
                db.autocommit = True
                if not db.execute("SELECT pg_try_advisory_lock(70641916) AS ok").fetchone()["ok"]:
                    stop.wait(5)
                    continue
                db.execute("UPDATE mesh.integration_state SET enabled=service=ANY(%s),"
                           " share_repeater_location=%s,share_observer_location=%s",
                           (enabled, cfg["publish_repeater_location"], cfg["publish_observer_location"]))
                while not stop.is_set():
                    keys = local_keys(db, cfg)
                    tick = time.monotonic()
                    if tick >= next_fill:
                        db.execute("DELETE FROM mesh.radio_signature WHERE expires_at<=now()")
                        db.execute("""DELETE FROM mesh.integration_delivery WHERE
                                      (sent_at IS NULL AND expires_at<=now()) OR sent_at<now()-interval '30 days'""")
                        db.execute("""DELETE FROM mesh.integration_delivery q USING mesh.advert_reception a
                                      WHERE q.ingest_id=a.ingest_id AND q.service='map'
                                        AND q.sent_at IS NULL AND a.latitude IS NULL""")
                        for service in enabled:
                            fill_queue(db, service, cfg, keys)
                        next_fill = tick + 30
                    for service in SERVICES:
                        if service in enabled:
                            publisher.dispatch(db, service, keys)
                        if cfg["public_read_checks"] and tick >= next_read[service] and not stop.is_set():
                            error = None
                            try:
                                receive_public(db, publisher.api, cfg, service, keys)
                            except (OSError, ValueError, TypeError, AttributeError) as exc:
                                error = safe_error(exc)
                            db.execute("UPDATE mesh.integration_state SET checked_at=now(),read_error=%s WHERE service=%s",
                                       (error, service))
                            next_read[service] = tick + (1800 if service == "map" else 300)
                    stop.wait(3 if enabled else 15)
        except (psycopg.Error, OSError) as error:
            event("integration_worker_retry", logging.WARNING, kind=type(error).__name__)
            stop.wait(10)
