"""Local administration for registration, diagnostics and placement sessions."""

import argparse
import gzip
import json
import re
import secrets
import sys
from pathlib import Path

from psycopg import sql
from psycopg.types.json import Jsonb

from .air import KEY
from . import integrations
from .database import connect, credentials, digest_token
from .protocol import ID, INTERVALS, READ_ONLY, intervals, now, timestamp
from .server import read_config

SQL = Path(__file__).resolve().parents[1] / "sql"
ALERT_SETTINGS = {
    "battery_low_v": float, "decline_v_per_hour": float, "queue_depth": int, "tx_limit_pct": float,
    "clock_skew_seconds": int, "rx_error_pct": float, "rx_min_samples": int, "log_warning_bytes": int,
}



def migrate(db, timescale):
    db.execute("SELECT pg_advisory_xact_lock(70641914)")
    db.execute("CREATE SCHEMA IF NOT EXISTS mesh")
    db.execute("CREATE TABLE IF NOT EXISTS mesh.migration(version text PRIMARY KEY)")
    for path in sorted(SQL.glob("[0-9]*.sql")):
        if not db.execute("SELECT 1 FROM mesh.migration WHERE version=%s", (path.name,)).fetchone():
            db.execute(path.read_text(), prepare=False)
            db.execute("INSERT INTO mesh.migration VALUES (%s)", (path.name,))
    if timescale:
        db.execute((SQL / "timescale.sql").read_text(), prepare=False)


def collector_id(value):
    if not ID.fullmatch(value):
        raise argparse.ArgumentTypeError("invalid ID")
    return value


def select_row(db, statement, values):
    row = db.execute(statement, values).fetchone()
    if row is None:
        raise ValueError("no matching record")
    return row


def run(db, args):
    action = args.action
    if action == "migrate":
        migrate(db, args.timescale)
    elif action in ("register", "rotate-token"):
        token = args.token_file.read_text().strip() if args.token_file else secrets.token_urlsafe(32)
        if len(token) < 32 or len(token) > 256 or not token.isascii() or not all(char.isprintable() and not char.isspace() for char in token):
            raise ValueError("token must contain 32–256 printable ASCII characters without spaces")
        if action == "register":
            db.execute("INSERT INTO mesh.device(id,display_name,profile) VALUES (%s,%s,%s)",
                       (args.device, args.name, args.profile))
            db.execute("INSERT INTO mesh.collector(id,device_id,token_sha256) VALUES (%s,%s,%s)",
                       (args.collector, args.device, digest_token(token)))
        else:
            select_row(db, "UPDATE mesh.collector SET token_sha256=%s WHERE id=%s RETURNING id",
                       (digest_token(token), args.collector))
        return None if args.token_file else token
    elif action == "discovery":
        from .discovery import configure
        return configure(db, args)
    elif action == "configure":
        changes = dict(zip(INTERVALS, (getattr(args, key) for key in INTERVALS)))
        settings = {key: value for key, value in changes.items() if value is not None}
        intervals(settings)
        return select_row(db, "UPDATE mesh.collector SET settings=settings || %s WHERE id=%s RETURNING settings",
                          (Jsonb(settings), args.collector))
    elif action == "alert-config":
        changes = {key: getattr(args, key) for key in ALERT_SETTINGS if getattr(args, key) is not None}
        db.execute("INSERT INTO mesh.alert_setting(device_id) VALUES (%s) ON CONFLICT DO NOTHING", (args.device,))
        if changes:
            assignments = sql.SQL(",").join(sql.SQL("{}=%s").format(sql.Identifier(key)) for key in changes)
            db.execute(sql.SQL("UPDATE mesh.alert_setting SET {} WHERE device_id=%s").format(assignments),
                       (*changes.values(), args.device))
        return select_row(db, "SELECT * FROM mesh.alert_setting WHERE device_id=%s", (args.device,))
    elif action == "label-neighbor":
        prefix = args.prefix.upper()
        if not re.fullmatch(r"[0-9A-F]{8}", prefix):
            raise ValueError("neighbour prefix must have eight hexadecimal digits")
        return select_row(db, """INSERT INTO mesh.verified_neighbor_label(device_id,prefix,name,evidence)
         VALUES (%s,%s,%s,%s) ON CONFLICT(device_id,prefix) DO UPDATE SET name=EXCLUDED.name,
         evidence=EXCLUDED.evidence,set_at=now() RETURNING device_id,prefix,name""",
                          (args.device, prefix, args.name, args.evidence))
    elif action == "diagnose":
        select_row(db, "SELECT id FROM mesh.collector WHERE id=%s AND enabled FOR UPDATE", (args.collector,))
        if db.execute("""SELECT 1 FROM mesh.diagnostic WHERE collector_id=%s
                         AND created_at>now()-interval '15 seconds'""", (args.collector,)).fetchone():
            raise ValueError("wait 15 seconds between diagnostics for this collector")
        return select_row(
            db, """INSERT INTO mesh.diagnostic(collector_id,command,expires_at)
                   VALUES (%s,%s,clock_timestamp()+interval '5 minutes') RETURNING id,expires_at""",
            (args.collector, args.command),
        )
    elif action == "diagnostic-result":
        result = select_row(
            db, """SELECT command,created_at,expires_at,completed_at,status,raw_gzip
                   FROM mesh.diagnostic WHERE id=%s""", (args.job,),
        )
        raw = result.pop("raw_gzip")
        if raw is not None:
            result["raw"] = gzip.decompress(raw).decode(errors="replace")
        return result
    elif action == "placement-start":
        return select_row(
            db, """INSERT INTO mesh.placement(device_id,label,antenna,height_m,started_at,ended_at,notes)
                   VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id,started_at,ended_at""",
            (args.device, args.label, args.antenna, args.height, args.start or now(), args.end, args.notes),
        )
    elif action == "placement-finish":
        return select_row(db, """UPDATE mesh.placement SET ended_at=%s,notes=concat_ws(E'\\n',notes,%s::text)
                                 WHERE device_id=%s AND ended_at IS NULL RETURNING id,started_at,ended_at""",
                          (args.end or now(), args.notes, args.device))
    elif action == "annotate":
        return select_row(
            db, "INSERT INTO mesh.event(device_id,time,kind,detail) VALUES (%s,%s,%s,%s) RETURNING id",
            (args.device, args.at or now(), args.kind, Jsonb({"notes": args.notes})),
        )
    elif action == "placement-list":
        return db.execute("SELECT * FROM mesh.placement WHERE device_id=%s ORDER BY started_at DESC",
                          (args.device,)).fetchall()
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    preview = actions.add_parser("integration-preview")
    preview.add_argument("service", choices=integrations.SERVICES)
    preview.add_argument("--key")
    actions.add_parser("migrate").add_argument("--timescale", action="store_true")
    register = actions.add_parser("register")
    register.add_argument("collector", type=collector_id)
    register.add_argument("device", type=collector_id)
    register.add_argument("name")
    register.add_argument("--profile", default="repeater-a292187")
    register.add_argument("--token-file", type=Path)
    rotate = actions.add_parser("rotate-token")
    rotate.add_argument("collector", type=collector_id)
    rotate.add_argument("--token-file", type=Path)
    discovery = actions.add_parser("discovery")
    discovery.add_argument("operation", choices=("status","enable","disable","normal","diagnostic","once"))
    discovery.add_argument("--collectors", nargs="+", type=collector_id)
    discovery.add_argument("--interval", type=int, choices=(10,15), default=15)
    discovery.add_argument("--duration", type=int, default=120, help="diagnostic minutes")
    configure = actions.add_parser("configure")
    configure.add_argument("collector", type=collector_id)
    for key in INTERVALS:
        configure.add_argument(f"--{key}", type=int)
    thresholds = actions.add_parser("alert-config")
    thresholds.add_argument("device", type=collector_id)
    for key, cast in ALERT_SETTINGS.items():
        thresholds.add_argument("--" + key.replace("_","-"), type=cast)
    label = actions.add_parser("label-neighbor")
    label.add_argument("device", type=collector_id)
    label.add_argument("prefix")
    label.add_argument("name")
    label.add_argument("--evidence", required=True)
    diagnose = actions.add_parser("diagnose")
    diagnose.add_argument("collector", type=collector_id)
    diagnose.add_argument("command", choices=READ_ONLY)
    actions.add_parser("diagnostic-result").add_argument("job")
    for action in ("placement-start", "placement-finish", "placement-list", "annotate"):
        entry = actions.add_parser(action)
        entry.add_argument("device", type=collector_id)
        if action != "placement-list":
            entry.add_argument("--notes")
        if action in ("placement-start", "placement-finish"):
            entry.add_argument("--end", type=timestamp)
        if action == "placement-start":
            entry.add_argument("label")
            entry.add_argument("--antenna", required=True)
            entry.add_argument("--height", type=float)
            entry.add_argument("--start", type=timestamp)
        if action == "annotate":
            entry.add_argument("kind", choices=("antenna_change", "mount_change", "radio_change", "firmware_upgrade"))
            entry.add_argument("--at", type=timestamp)
    args = parser.parse_args()
    config = read_config(args.config)
    with connect(credentials("database", config.get("database_file"))) as db:
        if args.action == "integration-preview":
            if args.key and not KEY.fullmatch(args.key):
                parser.error("--key must be a full hexadecimal public key")
            output = json.dumps(
                integrations.preview(db, integrations.policy(config.get("integrations", {})),
                                     args.service, args.key.lower() if args.key else None),
                indent=2,
            )
        else:
            output = run(db, args)
    if output is not None:
        print(output)


if __name__ == "__main__":
    sys.exit(main())
