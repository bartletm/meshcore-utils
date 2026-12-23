"""Central scheduling and evidence for the single garage discovery stream."""

import json
import random
from datetime import timedelta
from uuid import UUID

from psycopg.types.json import Jsonb

from .protocol import timestamp


def configure(db, args):
    state = db.execute("SELECT *,now() AS stamp FROM mesh.discovery_schedule FOR UPDATE").fetchone()
    stamp = state["stamp"]
    if args.operation == "status":
        return db.execute("SELECT * FROM mesh.discovery_health").fetchone()
    collectors = args.collectors or state["collectors"]
    if args.collectors:
        rows = db.execute("""SELECT c.id FROM mesh.collector c JOIN mesh.device d ON d.id=c.device_id
                            WHERE c.enabled AND c.id=ANY(%s) AND d.profile='repeater-a292187'""",
                          (collectors,)).fetchall()
        if len(rows) != len(collectors):
            raise ValueError("choose distinct registered repeater collectors")
    if not collectors and args.operation != "disable":
        raise ValueError("specify --collectors for the garage on first use")
    if args.operation == "once":
        if state["manual_until"] and state["manual_until"] > stamp:
            raise ValueError("manual discovery already pending")
        if state["last_grant"] and stamp-state["last_grant"] < timedelta(minutes=10):
            raise ValueError("minimum ten minutes between discovery grants")
        db.execute("""UPDATE mesh.discovery_schedule SET collectors=%s,manual_until=now()+interval '60 seconds'""",
                   (collectors,))
    else:
        active = args.operation != "disable"
        diagnostic = args.operation == "diagnostic"
        if not 1 <= args.duration <= 1440:
            raise ValueError("duration must be 1–1440 minutes")
        until = stamp+timedelta(minutes=args.duration) if diagnostic else None
        due = next_slot(stamp, args.interval if diagnostic else 30, until) if active else None
        db.execute("""UPDATE mesh.discovery_schedule SET collectors=%s,enabled=%s,manual_until=NULL,
                      diagnostic_minutes=%s, diagnostic_until=%s,next_due=%s""",
                   (collectors, active, args.interval if diagnostic else None, until, due))
    return db.execute("SELECT * FROM mesh.discovery_health").fetchone()


def next_slot(stamp, minutes, until):
    if until and stamp+timedelta(minutes=minutes) < until:
        return stamp+timedelta(minutes=minutes)
    return stamp+timedelta(seconds=1800+random.randint(-120,120))


def baseline(db, device):
    # Use the complete counter interval straddling the hour boundary, never
    # interpolate away an early burst. The Pi checks the final counter live.
    samples = db.execute("""
        SELECT time,epoch,since,(value->>'tx_air_secs')::bigint AS tx,
               (delta->>'tx_air_secs')::int AS change,now()-time AS age
        FROM mesh.stat WHERE device_id=%s AND command='stats-radio'
          AND time>=now()-interval '62 minutes' ORDER BY time DESC,ingest_id DESC
    """, (device,)).fetchall()
    core = db.execute("""SELECT time,epoch,(value->>'uptime_secs')::bigint AS uptime FROM mesh.stat
                         WHERE device_id=%s AND command='stats-core' AND time BETWEEN
                         now()-interval '75 seconds' AND now() ORDER BY time DESC LIMIT 1""", (device,)).fetchone()
    if not core or not samples or not 0 <= samples[0]["age"].total_seconds() <= 75:
        return None
    newer = None
    for sample in samples:
        if sample["epoch"] != core["epoch"]:
            return None
        if newer and (newer["since"] != sample["time"] or newer["change"] is None
                      or newer["tx"]-sample["tx"] != newer["change"]
                      or not 0 < (newer["time"]-sample["time"]).total_seconds() <= 90):
            return None
        if sample["age"] >= timedelta(hours=1):
            return {"tx_start": sample["tx"], "tx_latest": samples[0]["tx"],
                    "sample_at": samples[0]["time"].isoformat(),
                    "boot": core["time"].timestamp()-core["uptime"]}
        newer = sample
    return None


def expire_unclaimed(db):
    """Log missed slots even when neither garage collector can check in."""
    state = db.execute("""SELECT *,now() AS stamp FROM mesh.discovery_schedule
        WHERE manual_until<=now() OR (enabled AND next_due<=now()-interval '90 seconds')
        FOR UPDATE""").fetchone()
    if not state:
        return
    stamp = state["stamp"]
    manual = state["manual_until"] is not None and state["manual_until"] <= stamp
    until = state["diagnostic_until"]
    mode = "diagnostic" if until and until > stamp else "normal"
    due = state["next_due"]
    if manual:
        missed = state["manual_until"] - timedelta(seconds=60)
        mode = "manual"
    else:
        missed = due
        due = next_slot(stamp, state["diagnostic_minutes"] or 30, until)
    db.execute("""INSERT INTO mesh.discovery(scheduled_at,mode,status,reason,completed_at)
                  VALUES (%s,%s,'skipped','no garage collector check-in',now())""", (missed,mode))
    db.execute("""UPDATE mesh.discovery_schedule SET next_due=%s,
                  manual_until=CASE WHEN %s THEN NULL ELSE manual_until END""", (due,manual))


def grant(db, collector, device):
    state = db.execute("""SELECT *,now() AS stamp FROM mesh.discovery_schedule
        WHERE %s=ANY(collectors) AND (manual_until IS NOT NULL OR (enabled AND next_due<=now()))
        FOR UPDATE""", (collector,)).fetchone()
    if not state:
        return None
    stamp = state["stamp"]
    manual = state["manual_until"] is not None
    until = state["diagnostic_until"]
    diagnostic = until and until > stamp
    mode = "manual" if manual else "diagnostic" if diagnostic else "normal"
    due = next_slot(stamp, state["diagnostic_minutes"] or 30, until) if state["enabled"] else None
    data = baseline(db, device)
    reason = None
    if manual and stamp >= state["manual_until"]:
        reason = "manual request expired"
    elif not manual and stamp-state["next_due"] > timedelta(seconds=90):
        reason = "collector check-in missed"
    elif state["last_grant"] and stamp-state["last_grant"] < timedelta(minutes=10):
        reason = "cooldown"
    elif not data:
        reason = "incomplete hour, stale samples or counter reset"
    db.execute("""UPDATE mesh.discovery_schedule SET manual_until=NULL,next_due=%s,
                  last_grant=CASE WHEN %s THEN now() ELSE last_grant END""", (due, reason is None))
    cycle = db.execute("""
        INSERT INTO mesh.discovery(device_id,collector_id,mode,status,reason,placement_id,experiment,antenna)
        SELECT %s,%s,%s,%s,%s,p.id,p.label,p.antenna FROM (SELECT 1) base LEFT JOIN LATERAL
          (SELECT * FROM mesh.placement WHERE device_id=%s AND started_at<=now()
           AND (ended_at IS NULL OR ended_at>now()) ORDER BY started_at DESC LIMIT 1) p ON true RETURNING id
    """, (device, collector, mode, "skipped" if reason else "granted", reason, device)).fetchone()
    if reason:
        return None
    return {**data, "id": str(cycle["id"]), "collector": collector, "issued": stamp.isoformat()}


def store(db, row, raw):
    data = json.loads(raw)
    cycle = db.execute("""SELECT * FROM mesh.discovery WHERE id=%s AND collector_id=%s
                          AND device_id=%s FOR UPDATE""",
                       (UUID(data["id"]), row["collector_id"], row["device_id"])).fetchone()
    if not cycle:
        raise ValueError("unknown discovery")
    if data["phase"] == "end" and cycle["status"] == "monitoring":
        finish(db, cycle, row["collected_at"], data)
        return
    if data["phase"] != "begin" or cycle["status"] != "granted":
        raise ValueError("unexpected discovery stage")
    requested = timestamp(data["requested"]) if data.get("requested") else None
    db.execute("""UPDATE mesh.discovery SET requested_at=%s,status=%s,reason=%s,cli_reply=%s,radio=%s,
                  noise_dbm=%s,tx_seconds=%s,duty_pct=%s,request_ms=%s,baseline_at=%s WHERE id=%s""",
               (requested, "monitoring" if requested else "skipped", data.get("reason"), data.get("reply"),
                Jsonb(data.get("radio")), data.get("noise"), data.get("tx"), data.get("duty"),
                data.get("ms"), data.get("baseline"), cycle["id"]))


def finish(db, cycle, end, data):
    start, device = cycle["requested_at"], cycle["device_id"]
    last = start+timedelta(seconds=60)
    scans = db.execute("""SELECT time,count FROM mesh.neighbor_scan WHERE device_id=%s
                          AND time BETWEEN %s AND %s ORDER BY time""", (device, start, end)).fetchall()
    points = [start, *(s["time"] for s in scans)]
    gap = max([(b-a).total_seconds() for a,b in zip(points,points[1:])] + [(end-points[-1]).total_seconds()])
    coverage = db.execute("""SELECT sum(extract(epoch FROM least(time,%s)-greatest(covered_from,%s))) AS seconds
        FROM mesh.log_snapshot WHERE device_id=%s AND covered_from IS NOT NULL
          AND time>%s AND time<=%s AND covered_from<%s""", (last,start,device,start,end,last)).fetchone()
    covered = float(coverage["seconds"] or 0)>=59.99
    packets = db.execute("""SELECT event_time,collected_at,sequence,direction,length,snr,rssi
        FROM mesh.discovery_packet WHERE device_id=%s AND collected_at>%s AND collected_at<=%s
        ORDER BY sequence""", (device,start,end)).fetchall()
    tx = [p for p in packets if p["direction"]=="TX" and p["length"]==12]
    failed = any(p["direction"]=="TX_FAIL" and p["length"]==12 for p in packets)
    # A new, matching TX in the first post-command dump is hardware TX evidence.
    # The firmware log omits the tag, so never assign a specific RX to it.
    observed = len(tx)==1 and not failed and (tx[0]["collected_at"]-start).total_seconds()<=12
    reason = cycle["reason"]
    if not reason and not observed:
        reason = "TX failed" if failed else "unique prompt TX unobserved"
    if not reason and (not covered or not data["continuous"] or points[-1]<last or gap>12 or end-last>timedelta(seconds=15)):
        reason = "incomplete response window"
    if not reason and data.get("truncated", False):
        reason = "possible CLI truncation"
    eligible = not reason
    candidate = any(p["direction"] == "RX" and p["length"] == 40 and
                    p["sequence"] > tx[0]["sequence"] for p in packets) if observed else False
    for packet in packets:
        for key in ("event_time","collected_at"):
            packet[key] = packet[key].isoformat()
    db.execute("""UPDATE mesh.discovery SET completed_at=%s,status=%s,reason=%s,scans=%s,max_gap_seconds=%s,
                  log_covered=%s,tx_observed=%s,eligible=%s,packets=%s WHERE id=%s""",
               (end,"complete" if eligible else "incomplete",reason,len(scans),gap,covered,
                True if observed else False if failed and not tx else None,eligible,Jsonb(packets),cycle["id"]))
    db.execute("""UPDATE mesh.neighbor_reception SET discovery_id=%s,
                  origin=CASE WHEN %s AND time BETWEEN %s AND %s THEN 'probable active' ELSE 'unknown' END
                  WHERE device_id=%s AND observed_at>%s AND observed_at<=%s
                    AND time BETWEEN %s-interval '2 seconds' AND %s+interval '2 seconds'""",
               (cycle["id"],eligible and candidate,start,last,device,start,end,start,last))
