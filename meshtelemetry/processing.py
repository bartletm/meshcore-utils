"""Transactional central processing for one collector response at a time."""

import gzip
import json
import logging
from datetime import UTC, datetime, timedelta
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from . import firmware as fw
from . import companion_data
from .database import connect
from .protocol import INVENTORY, LOG_ROTATION, MAX_CAPTURE, STATS, event, intervals
from .repeater_settings import POSITION_COMMAND

COVERAGE_TRANSITIONS = {"continuous", "initial", "rotation", "rotation_empty"}
MAX_PACKET_LOG_AGE = timedelta(days=30)


def report(db, row, kind, **detail):
    db.execute("INSERT INTO mesh.event(device_id,time,kind,detail) VALUES (%s,%s,%s,%s)",
               (row["device_id"], row["collected_at"], kind, Jsonb(detail)))


def store_log(db, row, raw):
    lines = fw.log_lines(raw)
    collected = row["collected_at"]
    device = row["device_id"]
    state = db.execute("SELECT * FROM mesh.log_state WHERE device_id=%s", (device,)).fetchone()
    if state and collected < state["last_complete"]:
        report(db, row, "out_of_order_log", ingest_id=row["ingest_id"])
        return "older log snapshot requires operator review"
    current = fw.fingerprints(lines)
    previous = bytes(state["hashes"]) if state else b""
    skip, transition = fw.overlap(previous, current)
    if state and state["prior_status"] in {"rotated", "rotation_empty"}:
        if not current:
            transition = "rotation_empty"
        elif transition == "truncated":
            transition = "rotation_partial"
        elif transition != "continuous":
            # A confirmed erase begins a new occurrence sequence even if
            # packet lines happen to match the old file's suffix.
            skip, transition = 0, "rotation"
    sequence = state["next_sequence"] if state else 1
    highest = state["high_event_time"] if state else None
    # Keep a previous non-empty baseline after a transient empty or strict
    # prefix response. A following full dump should not duplicate its tail.
    keep_baseline = transition in {"empty", "truncated", "rotation_empty", "rotation_partial"}
    if transition not in COVERAGE_TRANSITIONS:
        report(db, row, f"log_{transition}", previous_lines=len(previous) // 16,
               current_lines=len(lines), matched_lines=skip)
    good, errors, ignored, clock_reported = [], 0, 0, False
    for offset, line in enumerate(lines[skip:], sequence):
        try:
            fields = fw.packet(line)
        except ValueError:
            errors += 1
            continue
        event_time = fields[0]
        if collected - event_time > MAX_PACKET_LOG_AGE:
            ignored += 1
            continue
        if highest and event_time < highest and not clock_reported:
            report(db, row, "packet_clock_regression", packet_time=event_time.isoformat())
            clock_reported = True
        highest = max(highest, event_time) if highest else event_time
        good.append((device, offset, event_time, collected, row["accepted_at"], row["ingest_id"],
                     *fields[1:], line, fw.PARSER))
    if good:
        with db.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO mesh.packet
                   (device_id,sequence,event_time,collected_at,accepted_at,ingest_id,direction,length,
                    payload_length,type_id,packet_type,route,rssi,snr,score,src_hash,dst_hash,raw_line,parser)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                good,
            )
        db.execute(
            """INSERT INTO mesh.packet_hourly(device_id,time,direction,type_id,route,count,bytes)
               SELECT device_id,date_bin(interval '1 hour',event_time,'2000-01-01 UTC'),
                      direction,type_id,route,count(*),sum(length)
               FROM mesh.packet WHERE device_id=%s AND ingest_id=%s AND event_time BETWEEN %s AND %s
               GROUP BY 1,2,3,4,5
               ON CONFLICT(device_id,time,direction,type_id,route) DO UPDATE SET
                 count=mesh.packet_hourly.count+EXCLUDED.count,bytes=mesh.packet_hourly.bytes+EXCLUDED.bytes""",
            (device, row["ingest_id"], min(item[2] for item in good), max(item[2] for item in good)),
        )
    if ignored:
        report(db, row, "packet_log_old_entries_ignored", count=ignored)
    usable = transition in COVERAGE_TRANSITIONS and not (errors or ignored)
    covered_from = None
    if state and usable and state["prior_status"] in {"good", "rotation_empty"}:
        gap = collected - state["last_complete"]
        if timedelta(0) < gap <= timedelta(seconds=intervals(row["settings"])["log"] * 2.5):
            covered_from = state["last_complete"]
    prior_status = {"rotation_empty": "rotation_empty", "rotation_partial": "rotated"}.get(transition)
    if prior_status is None:
        prior_status = "good" if usable else "gap"
    db.execute(
        """INSERT INTO mesh.log_snapshot VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (row["ingest_id"], device, collected, covered_from, transition, len(lines), len(good), errors, row["raw_bytes"]),
    )
    db.execute(
        """INSERT INTO mesh.log_state VALUES (%s,%s,%s,%s,%s,%s)
           ON CONFLICT(device_id) DO UPDATE SET hashes=EXCLUDED.hashes,next_sequence=EXCLUDED.next_sequence,
            last_complete=EXCLUDED.last_complete,high_event_time=EXCLUDED.high_event_time,
            prior_status=EXCLUDED.prior_status""",
        (device, previous if keep_baseline else current, sequence + len(lines) - skip,
         collected, highest, prior_status),
    )
    if errors:
        report(db, row, "packet_parse_failure", count=errors)
        return f"{errors} packet log line(s) could not be parsed"
    return None


def store_log_rotation(db, row, raw):
    marker = json.loads(raw)
    if not isinstance(marker, dict) or set(marker) != {"archive_id", "archive_bytes"}:
        raise ValueError("invalid log rotation marker")
    archive_id = UUID(str(marker["archive_id"]))
    archive_bytes = marker["archive_bytes"]
    if type(archive_bytes) is not int or not 1 <= archive_bytes <= MAX_CAPTURE:
        raise ValueError("invalid archived log size")
    receipt = db.execute("SELECT 1 FROM mesh.receipt WHERE collector_id=%s AND delivery_id=%s",
                         (row["collector_id"], archive_id)).fetchone()
    if not receipt:
        raise ValueError("rotation marker has no durable archive receipt")
    state = db.execute("SELECT last_complete FROM mesh.log_state WHERE device_id=%s", (row["device_id"],)).fetchone()
    if state and row["collected_at"] < state["last_complete"]:
        raise ValueError("log rotation marker predates the current snapshot")
    # Preserve the previous fingerprint until the next nonempty snapshot, in
    # case the device briefly returned EOF for a file it could not open.
    db.execute("UPDATE mesh.log_state SET prior_status='rotated' WHERE device_id=%s", (row["device_id"],))
    report(db, row, "packet_log_rotated", archive_id=str(archive_id), archived_bytes=archive_bytes,
           notes="Pi archived the packet log before erase. Packets arriving between dump and erase may be missing.")


def core(db, row, running, value):
    time = row["collected_at"]
    uptime = value["uptime_secs"]
    epoch, prior = running["epoch"], running["uptime"]
    estimate = time - timedelta(seconds=uptime)
    if running["last_core"] and time <= running["last_core"]:
        return epoch, False
    if prior is not None and uptime < prior:
        gap = (time - running["last_core"]).total_seconds()
        if prior >= fw.UPTIME_WRAP * 0.99 and abs((fw.UPTIME_WRAP - prior + uptime) - gap) <= 5:
            estimate = running["boot_estimate"]
            report(db, row, "uptime_wrap")
        else:
            epoch += 1
            report(db, row, "device_reboot", previous_uptime=prior, uptime=uptime)
            # Logging is volatile in this firmware. Only schedule a fresh
            # observed reboot, and keep this command opt-out on the collector.
            db.execute(
                """INSERT INTO mesh.diagnostic (collector_id,command,expires_at)
                   SELECT %s,'log start',clock_timestamp()+interval '5 minutes'
                   WHERE %s > clock_timestamp()-interval '10 minutes'""",
                (row["collector_id"], time),
            )
    elif running["boot_estimate"]:
        estimate = running["boot_estimate"]
    errors = value["errors"]
    value["boot_estimate"] = estimate.isoformat()
    value["battery_v"] = value["battery_mv"] / 1000
    value["error_flags"] = [fw.ERRORS.get(bit, f"Unknown bit {bit}") for bit in range(16) if errors & (1 << bit)]
    new_flags = errors & ~(running["error_mask"] or 0)
    if new_flags:
        report(db, row, "new_device_errors", mask=new_flags)
    db.execute(
        """UPDATE mesh.device SET last_core=%s, uptime=%s,boot_estimate=%s,epoch=%s,error_mask=%s WHERE id=%s""",
        (time, uptime, estimate, epoch, errors, row["device_id"]),
    )
    return epoch, True


def store_stats(db, row, raw, running):
    command, time, device = row["command"], row["collected_at"], row["device_id"]
    value = fw.stats(command, raw)
    epoch, delta, since = running["epoch"], {}, None
    if command == "stats-core":
        epoch, _ = core(db, row, running, value)
    else:
        previous = db.execute(
            "SELECT time,epoch,value FROM mesh.counter_head WHERE device_id=%s AND command=%s", (device, command),
        ).fetchone()
        if previous and time > previous["time"] and previous["epoch"] == epoch:
            since = previous["time"]
            delta, changes = fw.counter_deltas(command, previous["value"], value, (time - since).total_seconds())
            if changes:
                report(db, row, "counter_transition", command=command, fields=changes)
        db.execute(
            """INSERT INTO mesh.counter_head VALUES (%s,%s,%s,%s,%s)
               ON CONFLICT(device_id,command) DO UPDATE SET time=EXCLUDED.time,epoch=EXCLUDED.epoch,value=EXCLUDED.value
               WHERE mesh.counter_head.time < EXCLUDED.time""",
            (device, command, time, epoch, Jsonb(value)),
        )
    db.execute("INSERT INTO mesh.stat VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
               (device, command, time, row["ingest_id"], epoch, Jsonb(value), Jsonb(delta), since))


def store_neighbors(db, row, raw):
    device, time, ingest = row["device_id"], row["collected_at"], row["ingest_id"]
    entries = fw.neighbors(raw, time)
    db.execute("INSERT INTO mesh.neighbor_scan VALUES (%s,%s,%s,%s)", (device, time, ingest, len(entries)))
    # Associate scans as they arrive so a lost final marker leaves unknown
    # window evidence instead of mislabelling the readings as passive.
    cycle = db.execute("""SELECT id FROM mesh.discovery WHERE device_id=%s AND status='monitoring'
                          AND requested_at BETWEEN %s-interval '75 seconds' AND %s
                          ORDER BY requested_at DESC LIMIT 1""", (device, time, time)).fetchone()
    for prefix, age, heard, snr in entries:
        db.execute("INSERT INTO mesh.neighbor_observation VALUES (%s,%s,%s,%s,%s,%s,%s)",
                   (device, prefix, time, ingest, heard, age, snr))
        db.execute(
            """INSERT INTO mesh.neighbor VALUES (%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT(device_id,prefix) DO UPDATE SET
                 first_seen=least(mesh.neighbor.first_seen,EXCLUDED.first_seen),
                 last_seen=greatest(mesh.neighbor.last_seen,EXCLUDED.last_seen),
                 last_heard=CASE WHEN EXCLUDED.last_seen >= mesh.neighbor.last_seen
                    THEN EXCLUDED.last_heard ELSE mesh.neighbor.last_heard END,
                 snr=CASE WHEN EXCLUDED.last_seen >= mesh.neighbor.last_seen THEN EXCLUDED.snr ELSE mesh.neighbor.snr END,
                 best_snr=greatest(mesh.neighbor.best_snr,EXCLUDED.best_snr)""",
            (device, prefix, time, time, heard, snr, snr),
        )
    if cycle:
        db.execute("""UPDATE mesh.neighbor_reception SET discovery_id=%s WHERE device_id=%s
                      AND observed_at=%s AND ingest_id=%s""", (cycle["id"], device, time, ingest))


def store_clock(db, row, raw, running):
    value = fw.response(raw, "clock")[0]
    clock = datetime.strptime(value, "%H:%M - %d/%m/%Y UTC").replace(tzinfo=UTC)
    # Firmware discards seconds. Compare the minute midpoint and expose uncertainty.
    midpoint = row["started_at"] + (row["collected_at"] - row["started_at"]) / 2
    skew = (clock + timedelta(seconds=30) - midpoint).total_seconds()
    prior = running["last_skew_seconds"]
    if prior is not None and abs(prior - skew) > 90:
        report(db, row, "device_clock_change", previous_seconds=prior, current_seconds=skew)
    db.execute("UPDATE mesh.device SET last_skew_seconds=%s WHERE id=%s", (skew, row["device_id"]))
    db.execute("INSERT INTO mesh.stat(device_id,command,time,ingest_id,epoch,value) VALUES (%s,%s,%s,%s,%s,%s)",
               (row["device_id"], "clock", row["collected_at"], row["ingest_id"], running["epoch"],
                Jsonb({"device_clock": clock.isoformat(), "skew_seconds": skew, "precision_seconds": 60})))


def store_health(db, row, raw):
    value = json.loads(raw)
    if not isinstance(value, dict) or type(value.get("serial_connected")) is not bool:
        raise ValueError("invalid collector health")
    for key in ("cpu_pct", "memory_pct", "cpu_temp_c", "disk_pct", "pending", "spool_bytes",
                "spool_dropped", "oldest_seconds", "upload_failures"):
        if key in value and not fw.number(value[key]):
            raise ValueError("invalid collector health field")
    db.execute("INSERT INTO mesh.collector_health VALUES (%s,%s,%s,%s)",
               (row["collector_id"], row["collected_at"], row["ingest_id"], Jsonb(value)))


def derive(db, row, raw):
    command = row["command"]
    running = db.execute("SELECT * FROM mesh.device WHERE id=%s FOR UPDATE", (row["device_id"],)).fetchone()
    if running["profile"] == "usb-companion" and command in companion_data.COMMANDS:
        companion_data.store(db, row, raw)
    elif command == POSITION_COMMAND:
        if running["profile"] != "repeater-a292187" or not isinstance(json.loads(raw), dict):
            raise ValueError("invalid repeater position result")
    elif command == "discovery":
        from .discovery import store
        store(db, row, raw)
    elif command == "health":
        store_health(db, row, raw)
    elif command in INVENTORY:
        value = fw.response(raw, command)[0].removeprefix("> ").strip()
        if not value or "\x00" in value:
            raise ValueError("invalid inventory value")
        if command == "get public.key" and (len(value) != 64 or any(c not in "0123456789abcdefABCDEF" for c in value)):
            raise ValueError("invalid public key response")
        db.execute(
            """INSERT INTO mesh.inventory VALUES (%s,%s,%s,%s)
               ON CONFLICT(device_id,command) DO UPDATE SET time=EXCLUDED.time,value=EXCLUDED.value
               WHERE mesh.inventory.time <= EXCLUDED.time""",
            (row["device_id"], command, row["collected_at"], value),
        )
    elif command != "log start":
        version = db.execute("SELECT value FROM mesh.inventory WHERE device_id=%s AND command='ver'",
                             (row["device_id"],)).fetchone()
        compatible = (not version or "a292187" in version["value"]
                      or version["value"].split(" ", 1)[0] == "dev-0e18fc8")
        if running["profile"] != "repeater-a292187" or not compatible:
            raise ValueError("no verified parser for this firmware")
        if command in STATS:
            store_stats(db, row, raw, running)
        elif command == "neighbors":
            store_neighbors(db, row, raw)
        elif command == "clock":
            store_clock(db, row, raw, running)
        elif command == "log":
            return store_log(db, row, raw)
        elif command == LOG_ROTATION:
            store_log_rotation(db, row, raw)
    return None


def process_one(dsn):
    with connect(dsn) as db:
        return process_next(db)


def process_next(db):
    with db.transaction():
        if not db.execute("SELECT pg_try_advisory_xact_lock(70641915) AS acquired").fetchone()["acquired"]:
            return False
        row = db.execute(
            """SELECT r.*, c.settings FROM mesh.raw_response r JOIN mesh.collector c ON c.id=r.collector_id
               WHERE r.processed_at IS NULL ORDER BY r.ingest_id LIMIT 1 FOR UPDATE OF r""",
        ).fetchone()
        if row is None:
            return False
        error = None
        if row["status"] == "complete":
            try:
                with db.transaction():
                    error = derive(db, row, gzip.decompress(row["raw_gzip"]))
            except (ValueError, OverflowError, IndexError, TypeError, KeyError, psycopg.DataError) as failure:
                error = str(failure).splitlines()[0][:180]
        if row["command"] == "log" and (error or row["status"] != "complete"):
            db.execute("""UPDATE mesh.log_state SET prior_status=CASE
                       WHEN prior_status IN ('rotated','rotation_empty') THEN 'rotated' ELSE 'gap' END
                       WHERE device_id=%s""", (row["device_id"],))
            if row["status"] != "serial_backoff":
                report(db, row, "log_issue", reason=error or row["status"])
        db.execute("INSERT INTO mesh.command_sample VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                   (row["ingest_id"], row["device_id"], row["collector_id"], row["command"], row["collected_at"],
                    row["duration_ms"], row["status"], error, row["raw_bytes"]))
        db.execute(
            """UPDATE mesh.diagnostic SET completed_at=clock_timestamp(),status=%s,raw_gzip=%s
               WHERE id=%s AND collector_id=%s AND command=%s AND completed_at IS NULL""",
            ("parse_error" if error else row["status"], row["raw_gzip"], row["delivery_id"],
             row["collector_id"], row["command"]),
        )
        db.execute("UPDATE mesh.raw_response SET processed_at=clock_timestamp(),parse_error=%s WHERE ingest_id=%s",
                   (error, row["ingest_id"]))
        if error:
            event("parse_failure", logging.WARNING, command=row["command"], ingest_id=row["ingest_id"])
    return True
