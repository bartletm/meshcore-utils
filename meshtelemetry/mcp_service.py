"""Read-only MeshCore observability tools for a private MCP connection."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import logging
import re
from uuid import UUID
import sqlite3
from pathlib import Path
from urllib.parse import urlencode

from .mcp_history import INVENTORY_COMMANDS

import psycopg
from psycopg.rows import dict_row
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
import uvicorn


LOG = logging.getLogger(__name__)
ANNOTATION_KINDS = (
    "device_reboot", "antenna_change", "mount_change", "radio_change",
    "firmware_upgrade", "device_clock_change",
)
DIAGNOSTIC_KINDS = ("counter_transition", "packet_clock_regression", "packet_parse_failure",
                    "log_discontinuous", "log_empty", "log_issue", "out_of_order_log",
                    "packet_log_old_entries_ignored", "packet_log_rotated")
REPEATERS = """
    SELECT DISTINCT r.device_id, r.name, r.model, r.firmware, r.serial_connected,
           r.last_contact, r.last_rx, r.last_tx, s.repeater_status,
           s.collector_status, s.last_core, s.battery_v, s.uptime,
           s.neighbor_count, s.neighbors_at, s.last_full_log, s.last_skew_seconds,
           radio.time AS radio_sample_at, radio.value AS radio_stats,
           packets.time AS packet_sample_at, packets.value AS packet_counters
    FROM mesh.radio_dashboard r
    LEFT JOIN mesh.status s USING (device_id)
    LEFT JOIN LATERAL (
        SELECT time, value FROM mesh.stat WHERE device_id=r.device_id
          AND command='stats-radio' ORDER BY time DESC, ingest_id DESC LIMIT 1
    ) radio ON true
    LEFT JOIN LATERAL (
        SELECT time, value FROM mesh.stat WHERE device_id=r.device_id
          AND command='stats-packets' ORDER BY time DESC, ingest_id DESC LIMIT 1
    ) packets ON true
    WHERE r.role='repeater'
    ORDER BY r.device_id
"""
COUNTERS = """
    SELECT
        sum(duration_seconds) FILTER (WHERE command='stats-packets') AS packet_covered_seconds,
        sum((delta->>'recv')::bigint) AS rx_packets,
        sum((delta->>'sent')::bigint) AS tx_packets,
        sum((delta->>'recv_errors')::bigint) AS rx_errors,
        sum((delta->>'flood_rx')::bigint) AS flood_rx,
        sum((delta->>'direct_rx')::bigint) AS direct_rx,
        sum((delta->>'flood_tx')::bigint) AS flood_tx,
        sum((delta->>'direct_tx')::bigint) AS direct_tx,
        sum(duration_seconds) FILTER (WHERE command='stats-radio') AS radio_covered_seconds,
        sum((delta->>'rx_air_secs')::float8) AS rx_air_seconds,
        sum((delta->>'tx_air_secs')::float8) AS tx_air_seconds
    FROM mesh.stat_delta
    WHERE device_id=%s AND since >= %s AND time <= %s AND duration_seconds > 0
      AND command IN ('stats-packets', 'stats-radio')
"""
SIGNALS = """
    SELECT count(*) AS noise_samples,
           avg((value->>'noise_floor')::float8) AS noise_mean_dbm,
           min((value->>'noise_floor')::float8) AS noise_min_dbm,
           max((value->>'noise_floor')::float8) AS noise_max_dbm,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY (value->>'noise_floor')::float8)
               AS noise_median_dbm
    FROM mesh.stat
    WHERE device_id=%s AND time >= %s AND time < %s AND command='stats-radio'
      AND value->>'noise_floor' IS NOT NULL
"""
LOG_METRICS = """
    SELECT count(*) FILTER (WHERE direction='RX') AS observed_rx_packets,
           count(*) FILTER (WHERE direction='TX') AS observed_tx_packets,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY rssi)
               FILTER (WHERE direction='RX') AS median_rssi_dbm,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY snr)
               FILTER (WHERE direction='RX') AS median_snr_db,
           max(rssi) FILTER (WHERE direction='RX') AS best_rssi_dbm,
           max(snr) FILTER (WHERE direction='RX') AS best_snr_db
    FROM mesh.packet p WHERE device_id=%s AND event_time >= %s AND event_time < %s
"""
NEIGHBOR_NAMES = """
    LEFT JOIN mesh.neighbor_identity registry ON registry.device_id=n.device_id AND registry.prefix=n.prefix
"""


def normalize(value):
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {key: normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(item) for item in value]
    return value


def parse_time(value):
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if result.tzinfo is None:
            raise ValueError
        return result.astimezone(timezone.utc)
    except (ValueError, AttributeError, OverflowError):
        raise ToolError("Use an ISO 8601 timestamp with timezone, for example 2026-12-22T17:00:00Z.") from None


def window(start, end, minutes):
    stop = parse_time(end) if end else datetime.now(timezone.utc)
    try:
        begin = parse_time(start) if start else stop - timedelta(minutes=minutes)
    except OverflowError:
        raise ToolError("Invalid time range.") from None
    if begin >= stop:
        raise ToolError("The time range must be positive.")
    return begin, stop


def divide(numerator, denominator, scale=1):
    if numerator is None or denominator is None or denominator <= 0:
        return None
    return float(numerator) * scale / float(denominator)


def page_bounds(start, end, minutes, limit, cursor):
    begin, stop = window(start, end, minutes)
    if not 1 <= limit <= 1000:
        raise ToolError("limit must be between 1 and 1000.")
    if not cursor:
        return begin, stop, begin, -1
    try:
        timestamp, key = cursor.rsplit("|", 1)
        after = parse_time(timestamp)
        after_id = int(key)
        if not begin <= after < stop or not 0 <= after_id < 2**63:
            raise ValueError
    except (ValueError, AttributeError):
        raise ToolError("Use the next_cursor returned by the preceding page, with the same start and end.") from None
    return begin, stop, after, after_id


def page(rows, limit, time_field, id_field):
    more = len(rows) > limit
    rows = rows[:limit]
    cursor = None
    if more:
        last = rows[-1]
        stamp = last[time_field]
        cursor = f"{stamp.isoformat() if isinstance(stamp, datetime) else stamp}|{last[id_field]}"
    return {"rows": rows, "next_cursor": cursor}


def snapshot_time(value):
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


class Metrics:
    def __init__(self, database_file, grafana_url, history_file=None):
        self.database_file = Path(database_file)
        self.grafana_url = grafana_url.rstrip("/")
        self.history_file = Path(history_file) if history_file else None

    @contextmanager
    def connect(self):
        try:
            with psycopg.connect(
                self.database_file.read_text().strip(), row_factory=dict_row,
                connect_timeout=5,
                options="-c timezone=UTC -c statement_timeout=25000 -c default_transaction_read_only=on",
            ) as db:
                yield db
        except (OSError, psycopg.Error):
            LOG.warning("Telemetry database query or connection failed")
            raise ToolError("Telemetry database query could not be completed.") from None

    @contextmanager
    def history(self):
        if self.history_file is None:
            raise ToolError("Historical inventory and advertisement snapshot is unavailable.")
        try:
            with closing(sqlite3.connect(self.history_file.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                db.row_factory = sqlite3.Row
                yield db
        except sqlite3.Error:
            LOG.warning("History snapshot query failed")
            raise ToolError("Historical inventory and advertisement snapshot is unavailable.") from None

    def links(self, device_id, start=None, end=None):
        if not self.grafana_url:
            return {}
        params = {"orgId": 1, "var-repeater": device_id}
        if start is not None and end is not None:
            params.update({"from": int(start.timestamp()*1000), "to": int(end.timestamp()*1000)})
        return {
            "observability": f"{self.grafana_url}/d/meshcore-observability?{urlencode(params)}",
            "neighbours": f"{self.grafana_url}/d/meshcore-neighbours?{urlencode(params)}",
            "placement": f"{self.grafana_url}/d/meshcore-placement?{urlencode(params)}",
        }

    @staticmethod
    def require_device(db, device_id):
        row = db.execute(
            "SELECT name FROM mesh.radio_dashboard WHERE device_id=%s AND role='repeater' LIMIT 1",
            (device_id,),
        ).fetchone()
        if row is None:
            raise ToolError("Unknown repeater ID. Call list_repeaters to find valid IDs.")
        return row["name"]

    def summary(self, db, device_id, start, end):
        name = self.require_device(db, device_id)
        args = (device_id, start, end)
        counters = db.execute(COUNTERS, args).fetchone()
        seconds = (end-start).total_seconds()
        packet_seconds = counters["packet_covered_seconds"]
        radio_seconds = counters["radio_covered_seconds"]
        rx = counters["rx_packets"]
        errors = counters["rx_errors"]
        attempts = rx + errors if rx is not None and errors is not None else None
        counters.update(
            packet_coverage_pct=divide(packet_seconds, seconds, 100),
            radio_coverage_pct=divide(radio_seconds, seconds, 100),
            rx_per_covered_minute=divide(rx, packet_seconds, 60),
            tx_per_covered_minute=divide(counters["tx_packets"], packet_seconds, 60),
            rx_errors_per_covered_minute=divide(errors, packet_seconds, 60),
            rx_error_pct=divide(errors, attempts, 100),
            rx_airtime_pct=divide(counters["rx_air_seconds"], radio_seconds, 100),
            tx_airtime_pct=divide(counters["tx_air_seconds"], radio_seconds, 100),
        )
        logs = db.execute(LOG_METRICS, args).fetchone()
        coverage = db.execute("""
            SELECT sum(extract(epoch FROM least(time,%s)-greatest(covered_from,%s))) AS seconds
            FROM mesh.log_snapshot WHERE device_id=%s AND covered_from<%s AND time>%s
        """, (end, start, device_id, end, start)).fetchone()["seconds"]
        logs["coverage_pct"] = divide(coverage or 0, seconds, 100)
        covered = db.execute("""
            SELECT count(*) FILTER (WHERE p.direction='RX') AS rx,
                   count(*) FILTER (WHERE p.direction='TX') AS tx
            FROM mesh.packet p WHERE p.device_id=%s AND p.event_time>=%s AND p.event_time<%s
              AND EXISTS (SELECT 1 FROM mesh.log_snapshot s WHERE s.device_id=p.device_id
                  AND p.event_time>=s.covered_from AND p.event_time<s.time
                  AND s.time<p.event_time+interval '3 hours')
        """, args).fetchone()
        logs["rx_in_covered_intervals"] = covered["rx"]
        logs["tx_in_covered_intervals"] = covered["tx"]
        logs["rx_per_covered_minute"] = divide(covered["rx"], coverage, 60)
        logs["tx_per_covered_minute"] = divide(covered["tx"], coverage, 60)
        logs["packet_types"] = db.execute("""
            SELECT direction,packet_type,count(*) AS observed_count
            FROM mesh.packet WHERE device_id=%s AND event_time >= %s AND event_time < %s
            GROUP BY direction,packet_type ORDER BY observed_count DESC, direction, packet_type
        """, args).fetchall()
        return {
            "device_id": device_id, "name": name, "start": start, "end": end,
            "window_seconds": seconds, "counters": counters,
            "noise": db.execute(SIGNALS, args).fetchone(), "packet_log": logs,
            "grafana": self.links(device_id, start, end),
        }


def create_server(database_file, grafana_url, history_file=None):
    metrics = Metrics(database_file, grafana_url, history_file)
    mcp = MCPServer(
        "MeshCore", version="1.1.0", log_level="WARNING",
        instructions=(
            "Private read-only MeshCore repeater telemetry. Call list_repeaters for canonical device IDs. "
            "Times are UTC. Compare equivalent windows and check coverage, sample timestamps, firmware and "
            "annotations before drawing conclusions. Counter rates use fully contained polling intervals; "
            "observed packet logs may be incomplete. Null means unavailable, and neighbour scans are snapshots. "
            "RSSI/noise are dBm and SNR is dB. Packet log timestamps are device-clock times; use collected_at, "
            "clock samples and coverage to detect stale or shifted logs. The repeater CLI logs short source/destination "
            "hash bytes when present. These are not unique transmitter identities or complete packet hashes. "
            "Full advertisement hashes and relay paths come from the separate companion receiver. "
            "Raw history tools paginate in ascending time order; pass the returned start/end and next_cursor "
            "to retrieve the next page. No radio changes are supported."
        ),
    )
    annotations = ToolAnnotations(
        read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False,
    )

    @mcp.tool(annotations=annotations, structured_output=True)
    def list_repeaters() -> dict:
        """List repeater IDs and latest status, firmware, packet counters, noise, contact and Grafana links."""
        with metrics.connect() as db:
            rows = db.execute(REPEATERS).fetchall()
            for row in rows:
                row["grafana"] = metrics.links(row["device_id"])
            return normalize({"as_of": datetime.now(timezone.utc), "repeaters": rows})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_repeater_metrics(device_id: str, start: str | None = None, end: str | None = None,
                             minutes: int = 60) -> dict:
        """Summarize reception, errors, airtime, noise, packet log signal and packet types for a UTC window.
        Supply explicit ISO timestamps or minutes preceding end (default now). Check coverage before comparing."""
        begin, stop = window(start, end, minutes)
        with metrics.connect() as db:
            return normalize(metrics.summary(db, device_id, begin, stop))

    @mcp.tool(annotations=annotations, structured_output=True)
    def compare_reception(first_device_id: str, first_start: str, first_end: str,
                          second_device_id: str, second_start: str, second_end: str) -> dict:
        """Compare two explicitly dated reception trials, including different repeaters or periods on the same repeater."""
        first_begin, first_stop = window(first_start, first_end, 60)
        second_begin, second_stop = window(second_start, second_end, 60)
        with metrics.connect() as db:
            return normalize({
                "first": metrics.summary(db, first_device_id, first_begin, first_stop),
                "second": metrics.summary(db, second_device_id, second_begin, second_stop),
            })

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_reception_timeseries(device_id: str, start: str | None = None, end: str | None = None,
                                 minutes: int = 60, bucket_minutes: int = 5,
                                 bucket_seconds: int | None = None) -> dict:
        """Aligned time buckets for RX/TX logs, noise distribution, median RSSI/SNR, uptime,
        counter RX/TX/errors and airtime, plus Grafana five-minute rolling airtime.
        Choose bucket_seconds (30–86400) for sub-minute analysis or bucket_minutes (1–1440).
        Up to 1000 buckets. Counter deltas are prorated by interval overlap (1–180 second polls);
        use get_radio_samples and get_packet_history for original timestamps. Coverage is reported separately."""
        begin, stop = window(start, end, minutes)
        step = bucket_seconds if bucket_seconds is not None else bucket_minutes*60
        if not 30 <= step <= 86400 or (stop-begin).total_seconds() > step*1000:
            raise ToolError("Choose a bucket size of 30–86400 seconds and no more than 1000 buckets.")
        params = {"step":step, "start":begin, "end":stop, "device":device_id}
        with metrics.connect() as db:
            name = metrics.require_device(db, device_id)
            rows = db.execute("""
                WITH noise AS (
                    SELECT date_bin(make_interval(secs=>%(step)s),time,%(start)s) AS bucket,
                           count(*) AS noise_samples,
                           avg((value->>'noise_floor')::float8) AS noise_mean_dbm,
                           min((value->>'noise_floor')::float8) AS noise_min_dbm,
                           max((value->>'noise_floor')::float8) AS noise_max_dbm,
                           stddev_samp((value->>'noise_floor')::float8) AS noise_stddev_db
                    FROM mesh.stat WHERE device_id=%(device)s AND time>=%(start)s AND time<%(end)s
                      AND command='stats-radio' AND value->>'noise_floor' IS NOT NULL
                    GROUP BY 1
                ), signal AS (
                    SELECT date_bin(make_interval(secs=>%(step)s),event_time,%(start)s) AS bucket,
                           percentile_cont(0.5) WITHIN GROUP (ORDER BY rssi) AS median_rssi_dbm,
                           percentile_cont(0.5) WITHIN GROUP (ORDER BY snr) AS median_snr_db
                    FROM mesh.packet WHERE device_id=%(device)s AND event_time>=%(start)s
                      AND event_time<%(end)s AND direction='RX' GROUP BY 1
                ), core AS (
                    SELECT DISTINCT ON (bucket) date_bin(make_interval(secs=>%(step)s),time,%(start)s) AS bucket,
                           time AS uptime_sample_at,(value->>'uptime_secs')::bigint AS uptime_seconds
                    FROM mesh.stat WHERE device_id=%(device)s AND time>=%(start)s
                      AND time<%(end)s AND command='stats-core'
                    ORDER BY bucket,time DESC,ingest_id DESC
                ), airtime AS (
                    SELECT time,rx_pct,tx_pct,coverage_pct
                    FROM mesh.airtime(%(device)s,%(start)s,%(end)s,%(step)s) WHERE window_seconds=300
                )
                SELECT t.time AS bucket_start,b.stop AS bucket_end,
                       t.rx,t.tx,t.coverage_pct AS log_coverage_pct,
                       t.rx*60.0/b.seconds AS observed_rx_per_minute,
                       t.tx*60.0/b.seconds AS observed_tx_per_minute,
                       noise.noise_samples,noise.noise_mean_dbm,noise.noise_min_dbm,
                       noise.noise_max_dbm,noise.noise_stddev_db,signal.median_rssi_dbm,signal.median_snr_db,
                       core.uptime_sample_at,core.uptime_seconds,
                       cnt.packet_seconds*100/b.seconds AS packet_counter_coverage_pct,
                       cnt.radio_seconds*100/b.seconds AS radio_counter_coverage_pct,
                       cnt.rx AS estimated_counter_rx,cnt.tx AS estimated_counter_tx,
                       cnt.errors AS estimated_rx_errors,
                       cnt.rx*60/nullif(cnt.packet_seconds,0) AS counter_rx_per_covered_minute,
                       cnt.tx*60/nullif(cnt.packet_seconds,0) AS counter_tx_per_covered_minute,
                       cnt.errors*60/nullif(cnt.packet_seconds,0) AS rx_errors_per_covered_minute,
                       cnt.rx_air*100/nullif(cnt.radio_seconds,0) AS bucket_rx_airtime_pct,
                       cnt.tx_air*100/nullif(cnt.radio_seconds,0) AS bucket_tx_airtime_pct,
                       a.rx_pct AS rolling_5m_rx_airtime_pct,a.tx_pct AS rolling_5m_tx_airtime_pct,
                       a.coverage_pct AS rolling_5m_airtime_coverage_pct
                FROM mesh.traffic(%(device)s,%(start)s,%(end)s,%(step)s) t
                CROSS JOIN LATERAL (
                    SELECT least(t.time+make_interval(secs=>%(step)s),%(end)s) AS stop,
                           extract(epoch FROM least(t.time+make_interval(secs=>%(step)s),%(end)s)-t.time) AS seconds
                ) b
                LEFT JOIN noise ON noise.bucket=t.time LEFT JOIN signal ON signal.bucket=t.time
                LEFT JOIN core ON core.bucket=t.time LEFT JOIN airtime a ON a.time=b.stop
                CROSS JOIN LATERAL (
                    SELECT sum(overlap.seconds) FILTER (WHERE command='stats-packets') AS packet_seconds,
                           sum(overlap.seconds) FILTER (WHERE command='stats-radio') AS radio_seconds,
                           sum((s.delta->>'recv')::float8 * overlap.seconds/s.duration_seconds) AS rx,
                           sum((s.delta->>'sent')::float8 * overlap.seconds/s.duration_seconds) AS tx,
                           sum((s.delta->>'recv_errors')::float8 * overlap.seconds/s.duration_seconds) AS errors,
                           sum((s.delta->>'rx_air_secs')::float8 * overlap.seconds/s.duration_seconds) AS rx_air,
                           sum((s.delta->>'tx_air_secs')::float8 * overlap.seconds/s.duration_seconds) AS tx_air
                    FROM mesh.stat_delta s
                    CROSS JOIN LATERAL (
                        SELECT extract(epoch FROM least(s.time,b.stop)-greatest(s.since,t.time)) AS seconds
                    ) overlap
                    WHERE s.device_id=%(device)s AND s.command IN ('stats-packets','stats-radio')
                      AND s.time>t.time AND s.time<=b.stop+interval '180 seconds'
                      AND s.since<b.stop AND s.duration_seconds BETWEEN 1 AND 180
                ) cnt
                ORDER BY t.time
            """, params).fetchall()
            return normalize({"device_id": device_id, "name": name, "start": begin, "end": stop,
                              "bucket_minutes": step/60, "bucket_seconds": step, "points": rows,
                              "grafana": metrics.links(device_id, begin, stop)})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_annotations(device_id: str | None = None, start: str | None = None,
                        end: str | None = None, minutes: int = 10080, limit: int = 100,
                        kinds: list[str] | None = None) -> dict:
        """Read Grafana experiment annotations and timestamped equipment changes. Optional kinds filter:
        device_reboot, antenna_change, mount_change, radio_change, firmware_upgrade, device_clock_change,
        counter_transition, packet_clock_regression, packet_parse_failure, log_discontinuous,
        log_empty, log_issue, out_of_order_log, packet_log_old_entries_ignored, packet_log_rotated."""
        begin, stop = window(start, end, minutes)
        if not 1 <= limit <= 500:
            raise ToolError("limit must be 1–500.")
        selected_kinds = list(ANNOTATION_KINDS) if kinds is None else kinds
        if any(kind not in (*ANNOTATION_KINDS, *DIAGNOSTIC_KINDS) for kind in selected_kinds):
            raise ToolError("Unknown event kind.")
        with metrics.connect() as db:
            if device_id is not None:
                metrics.require_device(db, device_id)
            rows = db.execute("""
                SELECT e.device_id,e.time,e.kind,coalesce(e.detail->>'notes',e.kind) AS text,
                       jsonb_strip_nulls(jsonb_build_object(
                           'previous_uptime',e.detail->'previous_uptime','uptime',e.detail->'uptime',
                           'previous_seconds',e.detail->'previous_seconds','current_seconds',e.detail->'current_seconds',
                           'command',e.detail->'command','fields',e.detail->'fields',
                           'packet_time',e.detail->'packet_time','count',e.detail->'count',
                           'previous_lines',e.detail->'previous_lines','current_lines',e.detail->'current_lines',
                           'matched_lines',e.detail->'matched_lines','archived_lines',e.detail->'archived_lines',
                           'archived_bytes',e.detail->'archived_bytes'
                       )) AS measurements
                FROM mesh.event e WHERE e.time>=%s AND e.time<=%s AND e.kind=ANY(%s)
                  AND (%s::text IS NULL OR e.device_id=%s)
                  AND EXISTS (SELECT 1 FROM mesh.radio_dashboard r
                    WHERE r.device_id=e.device_id AND r.role='repeater')
                ORDER BY e.time DESC,e.id DESC LIMIT %s
            """, (begin, stop, selected_kinds, device_id, device_id, limit+1)).fetchall()
            return normalize({"start": begin, "end": stop, "annotations": rows[:limit],
                              "truncated": len(rows)>limit})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_neighbors(device_id: str, start: str | None = None, end: str | None = None,
                      minutes: int = 1440) -> dict:
        """Show latest repeater neighbour table and historical neighbours observed in a UTC window.
        Names are resolved from verified labels or a unique known infrastructure prefix; scans are snapshots."""
        begin, stop = window(start, end, minutes)
        with metrics.connect() as db:
            name = metrics.require_device(db, device_id)
            current = db.execute("""
                SELECT n.prefix,registry.name AS name,
                       CASE WHEN registry.ambiguous THEN 'ambiguous' WHEN n.verified_name IS NOT NULL THEN 'verified label' WHEN registry.public_key IS NOT NULL THEN 'verified advertisement' END AS name_source,
                       n.last_heard,n.snr AS last_snr_db,n.best_snr AS best_snr_db,n.table_observed_at
                FROM mesh.neighbor_current n
            """ + NEIGHBOR_NAMES + """
                WHERE n.device_id=%s AND n.in_current_table ORDER BY n.snr DESC,n.prefix
            """, (device_id,)).fetchall()
            history = db.execute("""
                WITH observations AS (
                    SELECT prefix,count(*) AS scan_observations,min(time) AS first_observed_at,
                           max(time) AS last_observed_at,max(last_heard) AS last_heard,
                           percentile_cont(0.5) WITHIN GROUP (ORDER BY snr) AS median_snr_db,
                           max(snr) AS best_snr_db
                    FROM mesh.neighbor_observation WHERE device_id=%s AND time>=%s AND time<%s
                    GROUP BY prefix
                )
                SELECT o.*,registry.name AS name,
                       CASE WHEN registry.ambiguous THEN 'ambiguous' WHEN n.verified_name IS NOT NULL THEN 'verified label' WHEN registry.public_key IS NOT NULL THEN 'verified advertisement' END AS name_source
                FROM observations o JOIN mesh.neighbor_current n ON n.device_id=%s AND n.prefix=o.prefix
            """ + NEIGHBOR_NAMES + """
                ORDER BY o.scan_observations DESC,o.prefix
            """, (device_id, begin, stop, device_id)).fetchall()
            return normalize({"device_id": device_id, "name": name, "start": begin, "end": stop,
                              "latest_table": current, "historical_scan_observations": history})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_placements(device_id: str | None = None, limit: int = 30) -> dict:
        """List recorded antenna and placement trials, notes, start and end times for comparison."""
        if not 1 <= limit <= 100:
            raise ToolError("limit must be 1–100.")
        with metrics.connect() as db:
            if device_id is not None:
                metrics.require_device(db, device_id)
            rows = db.execute("""
                SELECT device_id,label,antenna,height_m,started_at,ended_at,notes
                FROM mesh.placement WHERE (%s::text IS NULL OR device_id=%s)
                ORDER BY started_at DESC LIMIT %s
            """, (device_id, device_id, limit+1)).fetchall()
            return normalize({"placements": rows[:limit], "truncated": len(rows)>limit})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_packet_history(device_id: str, start: str | None = None, end: str | None = None,
                           minutes: int = 60, direction: str | None = None, packet_type: str | None = None,
                           source_hash: str | None = None, destination_hash: str | None = None,
                           limit: int = 200, cursor: str | None = None) -> dict:
        """Individual repeater RX/TX/TX_FAIL log observations at original timestamps, with RSSI/SNR,
        length, score, routing mode and recorded short source/destination hashes when available.
        Full packet hashes, hop paths and unique RF transmitter IDs are absent from this repeater CLI log.
        Paginate using next_cursor and the returned start/end. Device clock can be wrong; check collected_at."""
        begin, stop, after, after_id = page_bounds(start, end, minutes, limit, cursor)
        if direction not in (None, "RX", "TX", "TX_FAIL"):
            raise ToolError("direction must be RX, TX or TX_FAIL.")
        with metrics.connect() as db:
            name = metrics.require_device(db, device_id)
            rows = db.execute("""
                SELECT event_time,sequence,collected_at,direction,length,payload_length,type_id,
                       packet_type,route AS routing_mode,rssi AS rssi_dbm,snr AS snr_db,score,
                       src_hash AS source_hash_byte,dst_hash AS destination_hash_byte
                FROM mesh.packet WHERE device_id=%s AND event_time>=%s AND event_time<%s
                  AND (event_time,sequence)>(%s,%s)
                  AND (%s::text IS NULL OR direction=%s)
                  AND (%s::text IS NULL OR packet_type=%s)
                  AND (%s::text IS NULL OR src_hash=upper(%s))
                  AND (%s::text IS NULL OR dst_hash=upper(%s))
                ORDER BY event_time,sequence LIMIT %s
            """, (device_id, begin, stop, after, after_id, direction, direction, packet_type, packet_type,
                  source_hash, source_hash, destination_hash, destination_hash, limit+1)).fetchall()
            return normalize({"device_id": device_id, "name": name, "start": begin, "end": stop,
                              **page(rows, limit, "event_time", "sequence")})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_radio_samples(device_id: str, start: str | None = None, end: str | None = None,
                          minutes: int = 60, command: str | None = None,
                          limit: int = 200, cursor: str | None = None) -> dict:
        """Original-resolution telemetry polls with timestamp, epoch, original values, counter deltas and
        their interval start/duration. command may be stats-radio (noise, airtime), stats-packets (RX/TX
        and errors), stats-core (uptime, battery, error flags), clock, or omitted for all. Empty delta
        means no comparable prior poll; paginate using next_cursor and returned start/end."""
        if command not in (None, "stats-radio", "stats-packets", "stats-core", "clock"):
            raise ToolError("Unknown statistics command.")
        begin, stop, after, after_id = page_bounds(start, end, minutes, limit, cursor)
        with metrics.connect() as db:
            name = metrics.require_device(db, device_id)
            rows = db.execute("""
                SELECT time,ingest_id,command,epoch,value,delta,since,
                       extract(epoch FROM time-since) AS duration_seconds
                FROM mesh.stat WHERE device_id=%s AND time>=%s AND time<%s
                  AND (time,ingest_id)>(%s,%s) AND (%s::text IS NULL OR command=%s)
                ORDER BY time,ingest_id LIMIT %s
            """, (device_id, begin, stop, after, after_id, command, command, limit+1)).fetchall()
            return normalize({"device_id": device_id, "name": name, "start": begin, "end": stop,
                              **page(rows, limit, "time", "ingest_id")})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_neighbor_scans(device_id: str, start: str | None = None, end: str | None = None,
                           minutes: int = 1440, limit: int = 100, cursor: str | None = None) -> dict:
        """Original scans, including failures (null count) and successful empty scans (zero), timestamp, prefix,
        resolved identity, last_heard, age and SNR. Use to determine when individual neighbours disappear.
        A missed scan is missing evidence, and a repeated entry may be an older reception."""
        begin, stop, after, after_id = page_bounds(start, end, minutes, limit, cursor)
        with metrics.connect() as db:
            name = metrics.require_device(db, device_id)
            rows = db.execute("""
                WITH scans AS (
                    SELECT time,ingest_id,count,success,status FROM mesh.neighbor_scans
                    WHERE device_id=%s AND time>=%s AND time<%s AND (time,ingest_id)>(%s,%s)
                    ORDER BY time,ingest_id LIMIT %s
                )
                SELECT s.time,s.ingest_id,s.success,s.status,s.count AS table_count,
                       coalesce(entries.neighbors,'[]'::jsonb) AS neighbors
                FROM scans s
                LEFT JOIN LATERAL (
                    SELECT jsonb_agg(jsonb_build_object(
                        'prefix',o.prefix,'name',registry.name,
                        'name_source',CASE WHEN registry.ambiguous THEN 'ambiguous' WHEN n.verified_name IS NOT NULL THEN 'verified label' WHEN registry.public_key IS NOT NULL THEN 'verified advertisement' END,
                        'last_heard',o.last_heard,'age_seconds',o.age_seconds,'snr_db',o.snr
                    ) ORDER BY o.prefix) AS neighbors
                    FROM mesh.neighbor_observation o
                    LEFT JOIN mesh.neighbor_current n ON n.device_id=o.device_id AND n.prefix=o.prefix
            """ + NEIGHBOR_NAMES + """
                    WHERE o.device_id=%s AND o.time=s.time AND o.ingest_id=s.ingest_id
                ) entries ON true
                ORDER BY s.time,s.ingest_id
            """, (device_id, begin, stop, after, after_id, limit+1, device_id)).fetchall()
            return normalize({"device_id": device_id, "name": name, "start": begin, "end": stop,
                              **page(rows, limit, "time", "ingest_id")})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_log_coverage(device_id: str, start: str | None = None, end: str | None = None,
                         minutes: int = 60, limit: int = 200, cursor: str | None = None) -> dict:
        """Original packet-log retrieval snapshots and their covered_from/time intervals, continuity
        transitions, new packet count, parse errors and size. Missing covered_from means coverage is
        unconfirmed. Includes the snapshot immediately after end if it overlaps the selected window."""
        begin, stop, after, after_id = page_bounds(start, end, minutes, limit, cursor)
        with metrics.connect() as db:
            name = metrics.require_device(db, device_id)
            rows = db.execute("""
                SELECT time,ingest_id,covered_from,transition,line_count,new_count,parse_errors,bytes
                FROM mesh.log_snapshot WHERE device_id=%s AND time>=%s AND time<%s
                  AND (time,ingest_id)>(%s,%s)
                ORDER BY time,ingest_id LIMIT %s
            """, (device_id, begin, stop, after, after_id, limit+1)).fetchall()
            crossing = db.execute("""
                SELECT time,ingest_id,covered_from,transition,line_count,new_count,parse_errors,bytes
                FROM mesh.log_snapshot WHERE device_id=%s AND time>=%s AND covered_from<%s
                ORDER BY time,ingest_id LIMIT 1
            """, (device_id, stop, stop)).fetchone()
            return normalize({"device_id": device_id, "name": name, "start": begin, "end": stop,
                              **page(rows, limit, "time", "ingest_id"), "following_covered_snapshot": crossing})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_configuration_history(device_id: str, start: str | None = None, end: str | None = None,
                                  minutes: int = 43200, limit: int = 200, cursor: str | None = None,
                                  changes_only: bool = True) -> dict:
        """Retained historical hardware, firmware, radio parameters, TX power, advert intervals and
        duty cycle from actual collector inventory polls; latest inventory and prior observed value
        for each setting are also returned. By default show initial observations and changes;
        use changes_only=false for every poll. Snapshot refreshes every five minutes. Other manually
        changed settings (such as RX boost) are documented via experiment annotations when recorded."""
        begin, stop, after, after_id = page_bounds(start, end, minutes, limit, cursor)
        with metrics.connect() as db:
            name = metrics.require_device(db, device_id)
            current = db.execute("""
                SELECT command,time,value FROM mesh.inventory WHERE device_id=%s AND command=ANY(%s)
                ORDER BY command
            """, (device_id, list(INVENTORY_COMMANDS))).fetchall()
        with metrics.history() as db:
            info = dict(db.execute("SELECT * FROM snapshot").fetchone())
            prior = [dict(row) for row in db.execute("""
                SELECT command,time,value FROM (
                    SELECT command,time,value,row_number() OVER (PARTITION BY command ORDER BY time DESC,ingest_id DESC) AS rn
                    FROM inventory WHERE device_id=? AND time<?
                ) WHERE rn=1 ORDER BY command
            """, (device_id, snapshot_time(begin)))]
            rows = [dict(row) for row in db.execute("""
                WITH history AS (
                    SELECT ingest_id,time,command,value,
                           lag(value) OVER (PARTITION BY command ORDER BY time,ingest_id) AS prior_value
                    FROM inventory WHERE device_id=? AND time<?
                )
                SELECT * FROM history WHERE time>=? AND (time,ingest_id)>(?,?)
                  AND (?=0 OR prior_value IS NOT value)
                ORDER BY time,ingest_id LIMIT ?
            """, (device_id, snapshot_time(stop), snapshot_time(begin), snapshot_time(after),
                  after_id, changes_only, limit+1))]
            return normalize({"device_id": device_id, "name": name, "start": begin, "end": stop,
                              "snapshot": info, "settings_before_range": prior, "latest_inventory": current,
                              **page(rows, limit, "time", "ingest_id")})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_infrastructure_advertisements(start: str | None = None, end: str | None = None,
                                          minutes: int = 1440, receiver_id: str | None = None,
                                          origin_public_key: str | None = None, limit: int = 200,
                                          cursor: str | None = None) -> dict:
        """Verified infrastructure advertisements captured by a companion receiver, including actual packet
        hash, full public origin identity, routing path, hop count/hash width, RSSI and SNR. Receiver ID
        identifies the capturing radio; these data cannot be attributed to a garage repeater. Paths describe
        relays and may identify an origin distinct from the immediate RF transmitter. No locations or payloads."""
        begin, stop, after, after_id = page_bounds(start, end, minutes, limit, cursor)
        with metrics.history() as db:
            info = dict(db.execute("SELECT * FROM snapshot").fetchone())
            rows = [dict(row) for row in db.execute("""
                SELECT * FROM advertisement WHERE received_at>=? AND received_at<?
                  AND (received_at,ingest_id)>(?,?) AND (? IS NULL OR receiver_id=?)
                  AND (? IS NULL OR origin_public_key=lower(?))
                ORDER BY received_at,ingest_id LIMIT ?
            """, (snapshot_time(begin), snapshot_time(stop), snapshot_time(after), after_id,
                  receiver_id, receiver_id, origin_public_key, origin_public_key, limit+1))]
            return normalize({"start": begin, "end": stop, "snapshot": info,
                              **page(rows, limit, "received_at", "ingest_id")})

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_packet_breakdown(device_id: str, start: str | None = None, end: str | None = None,
                             minutes: int = 60, direction: str = "RX", group_by: str = "source_hash",
                             limit: int = 256) -> dict:
        """Aggregate observed packet counts and RSSI/SNR distributions by source_hash, destination_hash,
        packet_type or routing_mode over a selected time range. Hash bytes are ambiguous, may be absent,
        and cannot establish which specific physical transmitter emitted a packet. Compare matching groups
        across repeaters and time windows alongside log coverage and neighbour scans."""
        columns = {"source_hash": "src_hash", "destination_hash": "dst_hash",
                   "packet_type": "packet_type", "routing_mode": "route"}
        if group_by not in columns or direction not in ("RX", "TX", "TX_FAIL") or not 1 <= limit <= 1000:
            raise ToolError("Choose a supported grouping, direction and limit (1–1000).")
        begin, stop = window(start, end, minutes)
        with metrics.connect() as db:
            name = metrics.require_device(db, device_id)
            rows = db.execute(f"""
                SELECT {columns[group_by]} AS label,count(*) AS observed_packets,
                       count(rssi) AS rssi_samples,count(snr) AS snr_samples,
                       min(event_time) AS first_observed,max(event_time) AS last_observed,
                       percentile_cont(0.1) WITHIN GROUP (ORDER BY rssi) AS rssi_p10_dbm,
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY rssi) AS median_rssi_dbm,
                       percentile_cont(0.9) WITHIN GROUP (ORDER BY rssi) AS rssi_p90_dbm,
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY snr) AS median_snr_db
                FROM mesh.packet WHERE device_id=%s AND event_time>=%s AND event_time<%s AND direction=%s
                GROUP BY label ORDER BY observed_packets DESC,label NULLS LAST LIMIT %s
            """, (device_id, begin, stop, direction, limit+1)).fetchall()
            coverage = db.execute("""
                SELECT sum(extract(epoch FROM least(time,%s)-greatest(covered_from,%s))) AS seconds
                FROM mesh.log_snapshot WHERE device_id=%s AND covered_from<%s AND time>%s
            """, (stop, begin, device_id, stop, begin)).fetchone()["seconds"]
            return normalize({"device_id": device_id, "name": name, "start": begin, "end": stop,
                              "direction": direction, "group_by": group_by,
                              "log_coverage_pct": divide(coverage or 0, (stop-begin).total_seconds(), 100),
                              "groups": rows[:limit], "truncated": len(rows)>limit})

    def neighbor_page(query, device, start, end, prefix, limit, offset, mode="All", step=300, placement=None):
        begin, stop = window(start, end, 1440)
        if not 1 <= limit <= 500 or offset < 0:
            raise ToolError("Use a limit of 1–500 and a non-negative offset.")
        if prefix and not re.fullmatch("[0-9A-Fa-f]{8}",prefix):
            raise ToolError("Use an eight-digit hexadecimal prefix.")
        if mode not in ("All","Passive","Active"):
            raise ToolError("Use All, Passive or Active.")
        params = {"device":device,"start":begin,"end":stop,"prefix":prefix.upper() if prefix else None,
                  "limit":limit+1,"offset":offset,"mode":mode,"step":step,"placement":placement}
        with metrics.connect() as db:
            metrics.require_device(db, device)
            rows = db.execute(query+" LIMIT %(limit)s OFFSET %(offset)s",params).fetchall()
        return normalize({"device_id":device,"start":begin,"end":stop,"rows":rows[:limit],
                          "next_offset":offset+limit if len(rows)>limit else None})

    summary_sql = """
        SELECT * FROM mesh.neighbor_summary(%(device)s,%(start)s,%(end)s,%(mode)s,
            CASE WHEN %(placement)s::text IS NULL THEN NULL ELSE ARRAY[%(placement)s::text] END)
        WHERE (%(prefix)s::text IS NULL OR prefix=%(prefix)s) ORDER BY prefix
    """

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_neighbor_inventory(device_id: str, start: str | None = None, end: str | None = None,
                               prefix: str | None = None, mode: str = "All", placement: str | None = None,
                               limit: int = 100, offset: int = 0) -> dict:
        """Historical receiver inventory known before end, including silent peers. First seen is lifetime.
        Signal, last heard and counts use distinct estimated hearings in [start,end) UTC, default 24h.
        Visibility is the latest scan at end, stale after 150s. Active means during a probe, Passive outside.
        Use placement UUID or none for unassigned. Reuse start/end and next_offset. Ambiguous keys stay null."""
        return neighbor_page(summary_sql,device_id,start,end,prefix,limit,offset,mode,placement=placement)

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_neighbor_receptions(device_id: str, prefix: str | None = None, start: str | None = None,
                                end: str | None = None, mode: str = "All", limit: int = 100,
                                offset: int = 0) -> dict:
        """Distinct table changes in [start,end) UTC (default 24h). time estimates hearing from USB time
        minus age. observed_at is scan completion. Three seconds of jitter are suppressed. Active is a
        window association, Passive an outside-window scan. Unknown origin and null RSSI, outbound SNR
        or latency mean unavailable. Use get_neighbor_scans for repeated raw snapshots. Page via next_offset."""
        return neighbor_page("""
            SELECT h.*,n.name,n.ambiguous FROM mesh.neighbor_history h JOIN mesh.neighbor_identity n
            USING(device_id,prefix) WHERE device_id=%(device)s AND time>=%(start)s AND time<%(end)s
            AND (%(prefix)s::text IS NULL OR prefix=%(prefix)s) AND (%(mode)s='All' OR collection=%(mode)s)
            ORDER BY time,ingest_id,prefix
        """,device_id,start,end,prefix,limit,offset,mode)

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_discovery_cycles(device_id: str, start: str | None = None, end: str | None = None,
                             limit: int = 50, offset: int = 0) -> dict:
        """One row per discovery grant or skip in [start,end) UTC. Reuse bounds and next_offset.
        Null device_id indicates a shared missed slot with no collector. Count each cycle ID once.
        CLI OK is submission only. tx_observed requires a prompt matching direct TX log, with no tag.
        packets are unassigned control candidates with device and collector times, RSSI dBm and SNR dB.
        Eligible requires TX evidence and scan/log coverage. Null confirmed_count means unsupported."""
        return neighbor_page("""
            SELECT * FROM mesh.discovery_history WHERE (device_id=%(device)s OR device_id IS NULL) AND time>=%(start)s
            AND time<%(end)s ORDER BY time,id
        """,device_id,start,end,None,limit,offset)

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_discovery_responses(device_id: str, prefix: str | None = None, start: str | None = None,
                                end: str | None = None, limit: int = 100, offset: int = 0) -> dict:
        """Per-neighbour outcomes and underlying table changes by cycle in [start,end) UTC.
        Probable active is timing evidence and may be an advert. Stock CLI hides tag and peer SNR.
        No observed response can include rate limiting. Missing telemetry is ineligible. Page via next_offset."""
        return neighbor_page("""
            SELECT a.*,n.name,r.time AS heard,r.snr,r.rssi,r.outbound_snr,r.latency_ms,r.origin
            FROM mesh.neighbor_attempt a JOIN mesh.neighbor_identity n USING(device_id,prefix)
            LEFT JOIN mesh.neighbor_history r ON r.discovery_id=a.id AND r.prefix=a.prefix
            WHERE a.device_id=%(device)s AND a.time>=%(start)s AND a.time<%(end)s
            AND (%(prefix)s::text IS NULL OR a.prefix=%(prefix)s)
            ORDER BY a.time,a.id,a.prefix,r.ingest_id
        """,device_id,start,end,prefix,limit,offset)

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_neighbor_reliability(device_id: str, start: str | None = None, end: str | None = None,
                                 prefix: str | None = None, limit: int = 100, offset: int = 0) -> dict:
        """UTC window (default 24h) and trailing 1h, 6h, 24h at end, clipped to start.
        Each known peer gets one opportunity per eligible probe after first sighting. Probable percentage
        is timing-based yield. Confirmed percentage is null without tag evidence or attempts. Gaps may
        include outages. Missing historical discovery is never a miss. Page by next_offset."""
        return neighbor_page("""
            SELECT w.period,s.* FROM (VALUES ('selected',%(start)s::timestamptz),
                ('1h',%(end)s::timestamptz-interval '1 hour'),('6h',%(end)s::timestamptz-interval '6 hours'),
                ('24h',%(end)s::timestamptz-interval '24 hours')) w(period,begin_at)
            CROSS JOIN LATERAL mesh.neighbor_summary(%(device)s,greatest(w.begin_at,%(start)s),%(end)s) s
            WHERE (%(prefix)s::text IS NULL OR prefix=%(prefix)s) ORDER BY prefix,w.period
        """,device_id,start,end,prefix,limit,offset)

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_neighbor_visibility(device_id: str, prefix: str | None = None, start: str | None = None,
                                end: str | None = None, step_seconds: int = 300, mode: str = "All",
                                limit: int = 200, offset: int = 0) -> dict:
        """UTC buckets per known prefix. Passive scan means outside-probe hearing, origin unverified.
        No recent observation means at least one scan but no new hearing. Missing telemetry means no
        usable scan or incomplete probe. No observed response does not establish offline status.
        Use All, Passive or Active. Reuse start/end and next_offset, up to 10000 buckets per request."""
        begin, stop = window(start,end,1440)
        if not 60<=step_seconds<=86400 or (stop-begin).total_seconds()>step_seconds*10000:
            raise ToolError("Use 60–86400 seconds per bucket and at most 10000 buckets.")
        return neighbor_page("""
            SELECT * FROM mesh.neighbor_visibility(%(device)s,%(start)s,%(end)s,%(step)s,%(mode)s)
            WHERE (%(prefix)s::text IS NULL OR prefix=%(prefix)s) ORDER BY time,prefix
        """,device_id,start,end,prefix,limit,offset,mode,step_seconds)

    @mcp.tool(annotations=annotations, structured_output=True)
    def compare_neighbors(device_a: str, start_a: str, end_a: str, device_b: str, start_b: str, end_b: str,
                          prefix: str | None = None, mode: str = "All", limit: int = 100, offset: int = 0) -> dict:
        """Compare per-prefix inventory, SNR and eligible yields for two explicit UTC periods or receivers.
        Use get_placements for experiment bounds. Match by prefix with ambiguity checks. Counts depend on
        coverage and duration. Active includes timing candidates. Null confirmation is unsupported.
        Both pages use the same offset. Continue until both next_offset values are null."""
        return {"a":neighbor_page(summary_sql,device_a,start_a,end_a,prefix,limit,offset,mode),
                "b":neighbor_page(summary_sql,device_b,start_b,end_b,prefix,limit,offset,mode)}

    @mcp.tool(annotations=annotations, structured_output=True)
    def get_discovery_health(device_id: str, start: str | None = None, end: str | None = None,
                             limit: int = 100, offset: int = 0) -> dict:
        """Current shared schedule plus receiver scan coverage and skipped, incomplete or missing
        cycles in [start,end) UTC. Null device means a shared missed slot. Grants expire without retry. A successful empty scan counts
        as coverage. Historical absence of requests is no evidence of failure. Page via next_offset."""
        result = neighbor_page("""
            SELECT device_id,time,id,outcome,reason,tx_seconds,duty_pct,log_covered,scans,max_gap_seconds
            FROM mesh.discovery_history WHERE (device_id=%(device)s OR device_id IS NULL) AND time>=%(start)s AND time<%(end)s
              AND NOT eligible ORDER BY time,id
        """,device_id,start,end,None,limit,offset)
        with metrics.connect() as db:
            result["schedule"] = db.execute("SELECT * FROM mesh.discovery_health").fetchone()
            result["coverage"] = db.execute("""
                SELECT count(*) FILTER(WHERE success) AS successful,count(*) FILTER(WHERE NOT success) AS failed,
                       count(*) FILTER(WHERE count=0) AS empty,max(time) FILTER(WHERE success) AS last_good
                FROM mesh.neighbor_scans WHERE device_id=%s AND time>=%s AND time<%s
            """,(device_id,result["start"],result["end"])).fetchone()
        return normalize(result)


    return mcp


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-file", required=True)
    parser.add_argument("--grafana-url", default="")
    parser.add_argument("--grafana-url-file", type=Path)
    parser.add_argument("--history-file", type=Path)
    parser.add_argument("--port", type=int, default=8777)
    args = parser.parse_args()
    grafana_url = args.grafana_url_file.read_text().strip() if args.grafana_url_file else args.grafana_url
    mcp = create_server(args.database_file, grafana_url, args.history_file)
    app = mcp.streamable_http_app(
        json_response=True, stateless_http=True, max_request_body_size=65536, host="127.0.0.1",
    )
    uvicorn.run(app, host="127.0.0.1", port=args.port, access_log=False, proxy_headers=False)


if __name__ == "__main__":
    main()
