"""Generate Grafana dashboards and a file-provisionable unified alert group."""

import json
from pathlib import Path

ROOT = Path(__file__).parent
SOURCE = {"type": "postgres", "uid": "mesh-telemetry-postgres"}
REPEATER_QUERY = (
    "SELECT name AS __text,device_id AS __value FROM mesh.radio_dashboard "
    "WHERE role='repeater' ORDER BY name"
)
DEVICE = "device_id=${repeater:sqlstring}"
OBS_DEVICE = "device_id IN (${repeater:sqlstring})"
OBS_DEVICES = f"(SELECT DISTINCT device_id FROM mesh.radio_dashboard WHERE role='repeater' AND {OBS_DEVICE})"
FILTER = f"{DEVICE} AND $__timeFilter(event_time)"
START, END = "to_timestamp(${__from}/1000.0)", "to_timestamp(${__to}/1000.0)"
STEP = "greatest((${__interval_ms}/1000)::int,30)"
ACTIVITY = f"mesh.traffic(${{repeater:sqlstring}},{START},{END},{STEP})"
AIRTIME = f"mesh.airtime(${{repeater:sqlstring}},{START},{END},{STEP})"


def target(query, format="time_series", ref="A"):
    return {"refId": ref, "datasource": SOURCE, "editorMode": "code", "format": format,
            "rawQuery": True, "rawSql": query}


def query_var(name, title, query, default=None, include_all=False):
    model = {"name": name, "label": title, "type": "query", "datasource": SOURCE,
             "query": query, "definition": query, "refresh": 1, "sort": 1, "options": []}
    if include_all:
        model.update(multi=True, includeAll=True)
    if default:
        model["current"] = {"text": default[0], "value": default[1]}
    return model


def option_var(name, title, values):
    options = [{"text": value, "value": value, "selected": i == 0} for i, value in enumerate(values)]
    return {"name": name, "label": title, "type": "custom", "options": options,
            "current": options[0], "query": ",".join(values)}


def text_var(name, title):
    return {"name": name, "label": title, "type": "textbox", "query": "",
            "current": {"text": "", "value": ""}}


class Dashboard:
    def __init__(self, title, uid, variables, compare_repeaters=False):
        self.panels = []
        self.x = self.y = 0
        self.height = 0
        annotation_device = OBS_DEVICE if compare_repeaters else DEVICE
        annotation_text = ("device_id || ', ' || kind AS tags, device_id || ' · ' || "
                           "coalesce(detail->>'notes',kind) AS text" if compare_repeaters else
                           "kind AS tags, coalesce(detail->>'notes',kind) AS text")
        self.data = {
            "uid": uid, "title": title, "editable": True, "schemaVersion": 41, "version": 1,
            "timezone": "Europe/London", "refresh": "30s", "time": {"from": "now-24h", "to": "now"},
            "tags": ["meshcore", "radio"], "templating": {"list": variables}, "panels": self.panels,
            "annotations": {"list": [{
                "name": "Reboots and changes", "enable": True, "iconColor": "#E0B54B",
                "datasource": SOURCE, "target": target(
                    f"SELECT time, {annotation_text} FROM mesh.event "
                    f"WHERE {annotation_device} AND $__timeFilter(time) AND kind IN "
                    "('device_reboot','antenna_change','mount_change','radio_change','firmware_upgrade','device_clock_change') ORDER BY time",
                ),
            }]},
        }

    def line(self):
        if self.x:
            self.x = 0
            self.y += self.height
            self.height = 0

    def panel(self, title, typ, query=None, width=12, height=8, unit=None, description="", options=None,
              thresholds=None, scatter=False, stacked=False, overrides=None):
        if self.x + width > 24:
            self.line()
        name = {"row": "row", "text": "text", "xychart": "xychart"}.get(typ, typ)
        panel = {
            "id": len(self.panels) + 1, "type": name, "title": title, "description": description,
            "gridPos": {"x": self.x, "y": self.y, "w": width, "h": height}, "options": options or {},
        }
        self.x += width
        self.height = max(self.height, height)
        if query:
            queries = query if isinstance(query, list) else [query]
            format = "table" if typ in ("stat", "table", "piechart", "xychart", "barchart") else "time_series"
            panel.update(datasource=SOURCE, targets=[target(q, format, chr(65+i)) for i,q in enumerate(queries)])
        if typ == "stat":
            panel["options"].update(graphMode="none", colorMode="none", justifyMode="auto",
                                    reduceOptions={"calcs": ["lastNotNull"], "fields": "", "values": False})
        if typ == "timeseries":
            panel["fieldConfig"] = {"defaults": {"custom": {
                "drawStyle": "points" if scatter else "line", "showPoints": "always" if scatter else "auto",
                "pointSize": 4, "spanNulls": False, "lineWidth": 1, "fillOpacity": 16 if stacked else 5,
                "stacking": {"mode": "normal" if stacked else "none", "group": "A"},
            }}}
        if typ == "piechart":
            panel["options"].update(legend={"showLegend": True, "placement": "right", "displayMode": "table"},
                                    reduceOptions={"values": True, "calcs": ["lastNotNull"], "fields": "/^value$/"},
                                    displayLabels=["percent"])
        if typ == "table":
            panel["options"].update(showHeader=True, cellHeight="sm")
        if unit or thresholds or overrides:
            fields = panel.setdefault("fieldConfig", {"defaults": {}})
            if unit:
                fields["defaults"]["unit"] = unit
            if thresholds:
                fields["defaults"]["thresholds"] = {"mode": "absolute", "steps": thresholds}
                fields["defaults"]["color"] = {"mode": "thresholds"}
            if overrides:
                fields["overrides"] = overrides
        self.panels.append(panel)

    def section(self, title):
        self.line()
        self.panel(title, "row", width=24, height=1)
        self.line()

    def stat(self, title, query, unit=None, description=""):
        self.panel(title, "stat", query, width=4, height=3, unit=unit, description=description)

    def status(self, title, query, healthy, unhealthy):
        self.stat(title, query)
        panel = self.panels[-1]
        panel["options"]["colorMode"] = "value"
        panel["fieldConfig"] = {"defaults": {"mappings": [{"type": "value", "options": {
            "-1": {"text": unhealthy, "color": "red", "index": 0},
            "0": {"text": "Unknown", "color": "gray", "index": 1},
            "1": {"text": healthy, "color": "green", "index": 2},
        }}]}}

    def save(self):
        (ROOT / "dashboards").mkdir(exist_ok=True)
        (ROOT / "dashboards" / f'{self.data["uid"]}.json').write_text(json.dumps(self.data, indent=2) + "\n")


def state(value):
    return f"SELECT {value} FROM mesh.status WHERE {DEVICE}"


def stat_series(command, expression):
    return f"SELECT time,{expression} FROM mesh.stat WHERE {DEVICE} AND command='{command}' AND $__timeFilter(time) ORDER BY time"


def packet_counts(column, predicate="true"):
    return f"SELECT {column} AS metric,count(*) AS value FROM mesh.packet WHERE {FILTER} AND {predicate} GROUP BY 1 ORDER BY 2 DESC"


def packet_time(column, predicate="true"):
    return (f"SELECT $__timeGroupAlias(event_time,$__interval),{column} AS metric,count(*) AS value "
            f"FROM mesh.packet WHERE {FILTER} AND {predicate} GROUP BY 1,2 ORDER BY 1")


def health(*keys):
    fields = ",".join(f"(h.value->>'{key}')::double precision AS {key}" for key in keys)
    return f"""SELECT h.time,{fields} FROM mesh.collector_health h JOIN mesh.status s USING(collector_id)
               WHERE s.{DEVICE} AND $__timeFilter(h.time) ORDER BY h.time"""


def explorer_overrides():
    def rule(name, properties):
        return {"matcher": {"id": "byName", "options": name}, "properties": properties}
    return [
        rule("Direction", [
            {"id": "custom.cellOptions", "value": {"type": "color-text"}},
            {"id": "mappings", "value": [{"type": "value", "options": {
                "RX": {"text": "RX", "color": "light-blue", "index": 0},
                "TX": {"text": "TX", "color": "green", "index": 1},
                "TX_FAIL": {"text": "TX failed", "color": "red", "index": 2},
            }}]},
        ]),
        *[rule(name, [
            {"id": "custom.cellOptions", "value": {"type": "color-text"}},
            {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                {"color": "red", "value": None}, {"color": "orange", "value": moderate},
                {"color": "green", "value": strong},
            ]}},
        ]) for name, moderate, strong in [("RSSI", -115, -105), ("SNR", -8, 0)]],
        rule("Raw log", [{"id": "custom.width", "value": 460}, {"id": "custom.inspect", "value": True}]),
    ]


def observability():
    dashboard = Dashboard("MeshCore — Network Observability", "meshcore-observability", [
        query_var("repeater", "Repeater", "SELECT display_name AS __text,id AS __value FROM mesh.device WHERE profile<>'usb-companion' ORDER BY display_name"),
        option_var("tx_limit", "TX reference %", ["10", "5", "1", "20"]),
        option_var("direction", "Direction", ["All", "RX", "TX", "TX_FAIL"]),
        query_var("kind", "Packet type", f"SELECT 'All' AS __text,'All' AS __value UNION SELECT DISTINCT packet_type,type_id::text FROM mesh.packet WHERE {DEVICE}", ('All','All')),
        option_var("route", "Routing", ["All", "Flood", "Direct"]),
        text_var("source", "Source hash"), text_var("destination", "Destination hash"),
    ])
    dashboard.section("At a glance")
    dashboard.status("Repeater", state("CASE repeater_status WHEN 'Online' THEN 1 WHEN 'Unavailable' THEN -1 ELSE 0 END"),
                     "Online", "Unavailable")
    dashboard.status("Collector", state("CASE collector_status WHEN 'Online' THEN 1 WHEN 'Offline' THEN -1 ELSE 0 END"),
                     "Online", "Offline")
    dashboard.stat("Last core poll", state("extract(epoch FROM last_core)*1000"), "dateTimeAsIso")
    dashboard.stat("Battery", state("battery_v::float8"), "volt")
    dashboard.stat("Uptime", state("uptime"), "s")
    dashboard.stat("Neighbours", state("neighbor_count"), description="Entries in the latest successful scan.")
    dashboard.stat("RX observed", f"SELECT CASE WHEN count(rx)>0 THEN sum(rx) END FROM {ACTIVITY}")
    dashboard.stat("TX observed", f"SELECT CASE WHEN count(tx)>0 THEN sum(tx) END FROM {ACTIVITY}")
    dashboard.stat("RX errors", f"SELECT sum((delta->>'recv_errors')::bigint) FROM mesh.stat_delta WHERE {DEVICE} AND command='stats-packets' AND since>={START} AND time<={END}")
    dashboard.stat("TX queue", state("queue_len::int"))
    for direction in ("RX", "TX"):
        dashboard.stat(f"Since last {direction}", f"SELECT extract(epoch FROM now()-max(event_time)) FROM mesh.packet WHERE {DEVICE} AND direction='{direction}' AND event_time<=now()", "s")
    for field,unit in (("RSSI","dBm"), ("SNR","dB")):
        for name,expression in (("Best",f"max({field})"),("Median",f"percentile_cont(0.5) WITHIN GROUP(ORDER BY {field})")):
            dashboard.stat(f"{name} RX {field}", f"SELECT {expression} FROM mesh.packet WHERE {FILTER} AND direction='RX'", unit)
    dashboard.section("Radio activity")
    dashboard.panel("Packets per minute", "timeseries",
        f'SELECT time,rx*60.0/{STEP} AS "RX",tx*60.0/{STEP} AS "TX" FROM {ACTIVITY} ORDER BY time',
        description="Zero is displayed only where adjacent complete snapshots cover the bucket. Null indicates unavailable coverage.")
    dashboard.panel("Log retrieval coverage", "timeseries", f"SELECT time,coverage_pct FROM {ACTIVITY} ORDER BY time", unit="percent")
    dashboard.panel("Traffic by packet type", "timeseries", packet_time("packet_type", "direction IN ('RX','TX')"), stacked=True)
    dashboard.panel("Traffic by routing mode", "timeseries", packet_time("route", "direction IN ('RX','TX')"), stacked=True)
    dashboard.panel("Measured RX and TX airtime", "timeseries",
        f'SELECT time,rx_pct AS "RX",tx_pct AS "TX" FROM {AIRTIME} WHERE window_seconds=300 ORDER BY time',
        unit="percent", description="Five-minute rolling estimate from comparable device counters.")
    dashboard.panel("Rolling one-hour TX airtime", "timeseries",
        f'SELECT time,tx_pct AS "TX",${{tx_limit:sqlstring}}::float8 AS "Reference" FROM {AIRTIME} WHERE window_seconds=3600 ORDER BY time', unit="percent")
    dashboard.panel("Rolling airtime by time window", "timeseries", [
        f"SELECT time, {' ,'.join(f'{direction}_seconds AS \"{direction.upper()} {label}\"' for direction in ('rx','tx'))} "
        f"FROM {AIRTIME} WHERE window_seconds={seconds} ORDER BY time"
        for seconds,label in ((60,"1m"),(300,"5m"),(3600,"1h"),(86400,"24h"))
    ], unit="s")
    dashboard.panel("RX and TX bytes", "timeseries", f'SELECT time,rx_bytes AS "RX",tx_bytes AS "TX" FROM {ACTIVITY} ORDER BY time', unit="bytes")
    dashboard.section("Radio signal quality")
    for field,unit in (("rssi","dBm"),("snr","dB")):
        dashboard.panel(f"Packet {field.upper()}", "timeseries",
            f"SELECT event_time AS time,{field} FROM mesh.packet WHERE {FILTER} AND direction='RX' AND {field} IS NOT NULL ORDER BY time",
            unit=unit, scatter=True)
    dashboard.panel("Median packet signal", "timeseries",
        f"SELECT $__timeGroupAlias(event_time,$__interval),percentile_cont(0.5) WITHIN GROUP (ORDER BY rssi) AS \"RSSI\","
        f"percentile_cont(0.5) WITHIN GROUP (ORDER BY snr) AS \"SNR\" FROM mesh.packet WHERE {FILTER} AND direction='RX' GROUP BY 1 ORDER BY 1")
    dashboard.panel("Noise floor", "timeseries", stat_series("stats-radio", "(value->>'noise_floor')::float8 AS noise_floor"), unit="dBm")
    for field,title,unit in (("rssi","RX RSSI","dBm"),("snr","RX SNR","dB"),("score","Firmware packet score",None),("length","RX packet length","bytes")):
        dashboard.panel(f"{title} distribution", "histogram",
            f"SELECT event_time AS time,{field} FROM mesh.packet WHERE {FILTER} AND direction='RX' AND {field} IS NOT NULL ORDER BY time",
            unit=unit)
    dashboard.panel("RSSI versus SNR", "xychart",
        f"SELECT rssi AS RSSI,snr AS SNR FROM mesh.packet WHERE {FILTER} AND direction='RX' AND rssi IS NOT NULL AND snr IS NOT NULL ORDER BY event_time DESC LIMIT 10000",
        options={"seriesMapping": "manual", "series": [{"frame": 0, "x": "rssi", "y": "snr", "name": "RX"}]})
    dashboard.panel("RX signal statistics", "table",
        f"""SELECT min(rssi) AS "RSSI min",max(rssi) AS "RSSI max",avg(rssi) AS "RSSI mean",
        percentile_cont(0.1) WITHIN GROUP(ORDER BY rssi) AS "RSSI p10",
        percentile_cont(0.5) WITHIN GROUP(ORDER BY rssi) AS "RSSI p50",
        percentile_cont(0.9) WITHIN GROUP(ORDER BY rssi) AS "RSSI p90",
        min(snr) AS "SNR min",max(snr) AS "SNR max",avg(snr) AS "SNR mean",
        percentile_cont(0.1) WITHIN GROUP(ORDER BY snr) AS "SNR p10",
        percentile_cont(0.5) WITHIN GROUP(ORDER BY snr) AS "SNR p50",
        percentile_cont(0.9) WITHIN GROUP(ORDER BY snr) AS "SNR p90"
        FROM mesh.packet WHERE {FILTER} AND direction='RX'""")
    dashboard.section("Network activity")
    dashboard.panel("Packet types", "piechart", packet_counts("packet_type"), width=8)
    for field,title in (("src_hash","Source prefixes"),("dst_hash","Destination prefixes")):
        dashboard.panel(title, "barchart", packet_counts(field, f"{field} IS NOT NULL") + " LIMIT 15", width=8,
                        description="Abbreviated packet identifiers can collide.")
    dashboard.panel("Prefix pairs", "table", packet_counts("src_hash || ' → ' || dst_hash", "src_hash IS NOT NULL") + " LIMIT 40")
    dashboard.panel("Advertisements and control / discovery", "timeseries", packet_time("packet_type || ' ' || direction", "type_id IN (4,11)"))
    hour_columns = ", ".join(
        f'count(local_time) FILTER (WHERE extract(hour FROM local_time)={hour}) AS "{hour:02d}"'
        for hour in range(24)
    )
    dashboard.panel("Network activity by day and hour", "table",
        f"""WITH packets AS (
          SELECT event_time AT TIME ZONE 'Europe/London' AS local_time FROM mesh.packet WHERE {FILTER}
        )
        SELECT to_char(date '2025-01-06'+(day-1),'Dy') AS "Day",{hour_columns}
        FROM generate_series(1,7) day LEFT JOIN packets ON extract(isodow FROM local_time)=day
        GROUP BY day ORDER BY day""",
        width=24, height=8, description="Observed packets by London weekday and hour.",
        overrides=[{"matcher":{"id":"byRegexp","options":"/^[0-9]{2}$/"},"properties":[
            {"id":"custom.cellOptions","value":{"type":"color-background","mode":"gradient"}},
            {"id":"color","value":{"mode":"continuous-BlYlRd"}}]}])
    dashboard.panel("Packet and byte volumes by hour or day", "timeseries",
        f"""SELECT $__timeGroupAlias(time,$__interval),sum(count) FILTER (WHERE direction='RX') AS "RX packets",
        sum(count) FILTER (WHERE direction='TX') AS "TX packets"
        FROM mesh.packet_hourly WHERE {DEVICE} AND $__timeFilter(time) GROUP BY 1 ORDER BY 1""",
        description="Hourly packet rollups. Zoom out to compare longer periods.")
    dashboard.panel("Possible local retransmissions", "table",
        f"SELECT * FROM mesh.retransmissions(${{repeater:sqlstring}},{START},{END})",
        description="One matching RX candidate within five seconds, based on type, length, route and prefixes.")
    dashboard.section("Neighbour history")
    dashboard.panel("Recently observed neighbour table", "table",
        f"""SELECT prefix AS "Key prefix",verified_name AS "Verified name",first_seen AS "First seen",last_heard AS "Last heard (estimated)",
        round(extract(epoch FROM now()-last_heard)) AS "Age (seconds)",snr AS "Last SNR",
        best_snr AS "Best SNR",in_current_table AS "Listed at last scan",table_observed_at AS "Last scan"
        FROM mesh.neighbor_current WHERE {DEVICE} ORDER BY in_current_table DESC,last_heard DESC""", width=24,
        description="An entry can leave the bounded firmware table while the neighbour is still operating.")
    dashboard.panel("Neighbour count", "timeseries", f"SELECT time,count FROM mesh.neighbor_scan WHERE {DEVICE} AND $__timeFilter(time) ORDER BY time")
    dashboard.panel("Neighbour SNR", "timeseries", f"SELECT time,prefix AS metric,snr AS value FROM mesh.neighbor_observation WHERE {DEVICE} AND $__timeFilter(time) ORDER BY time", unit="dB", scatter=True)
    dashboard.section("Power and repeater health")
    dashboard.panel("Battery voltage", "timeseries", stat_series("stats-core", "(value->>'battery_v')::float8 AS voltage"), unit="volt")
    dashboard.panel("Battery change per poll", "timeseries",
        f"""SELECT time,voltage-lag(voltage) OVER(ORDER BY time) AS change FROM
        (SELECT time,(value->>'battery_v')::float8 AS voltage FROM mesh.stat WHERE {DEVICE}
        AND command='stats-core' AND $__timeFilter(time)) s ORDER BY time""", unit="volt")
    dashboard.panel("Device uptime", "timeseries", stat_series("stats-core","(value->>'uptime_secs')::bigint AS uptime"), unit="s")
    dashboard.panel("TX queue depth", "timeseries", stat_series("stats-core","(value->>'queue_len')::bigint AS queued"))
    dashboard.panel("RX errors and firmware packet rates", "timeseries",
        f"""SELECT time,(delta->>'recv_errors')::float8*60/duration_seconds AS "Errors/min",
          (delta->>'recv')::float8*60/duration_seconds AS "RX/min",
          (delta->>'sent')::float8*60/duration_seconds AS "TX/min"
          FROM mesh.stat_delta WHERE {DEVICE} AND command='stats-packets' AND $__timeFilter(time)
          AND duration_seconds>0 ORDER BY time""")
    dashboard.panel("Clock skew", "timeseries", stat_series("clock","(value->>'skew_seconds')::float8 AS skew"), unit="s",
                    description="Estimated device minus collector clock. The firmware clock command has one-minute precision.")
    dashboard.panel("Firmware and radio inventory", "table", f"SELECT command,value,time FROM mesh.inventory WHERE {DEVICE} AND command<>'get public.key' ORDER BY command")
    dashboard.panel("Device events and active error flags", "table", f"""SELECT time,kind,detail::text AS detail
        FROM mesh.event WHERE {DEVICE} AND $__timeFilter(time)
        UNION ALL SELECT last_core,'Current error flags',error_flags::text FROM mesh.status WHERE {DEVICE} AND last_core IS NOT NULL
        ORDER BY time DESC""")
    dashboard.section("Live packet explorer")
    dashboard.panel("Packet observations", "table",
        f"""SELECT p.event_time AS "Timestamp",d.display_name AS "Repeater",p.direction AS "Direction",
        p.packet_type AS "Packet type",p.route AS "Routing",p.src_hash AS "Source",p.dst_hash AS "Destination",
        p.length AS "Bytes",p.payload_length AS "Payload",p.rssi AS "RSSI",p.snr AS "SNR",p.score AS "Score",p.raw_line AS "Raw log"
        FROM mesh.packet p JOIN mesh.device d ON p.device_id=d.id WHERE {FILTER}
        AND (${{direction:sqlstring}}='All' OR p.direction=${{direction:sqlstring}})
        AND (${{kind:sqlstring}}='All' OR p.type_id::text=${{kind:sqlstring}})
        AND (${{route:sqlstring}}='All' OR p.route=${{route:sqlstring}})
        AND (${{source:sqlstring}}='' OR p.src_hash=upper(${{source:sqlstring}}))
        AND (${{destination:sqlstring}}='' OR p.dst_hash=upper(${{destination:sqlstring}}))
        ORDER BY p.event_time DESC,p.sequence DESC LIMIT 2000""",
        width=24,height=15,overrides=explorer_overrides())
    dashboard.section("Collector health")
    dashboard.status("USB serial", state("CASE WHEN health_at<now()-interval '2 minutes' OR health IS NULL THEN 0 "
                                         "WHEN (health->>'serial_connected')::bool THEN 1 ELSE -1 END"),
                     "Connected", "Disconnected")
    dashboard.stat("Latest full log", state("extract(epoch FROM last_full_log)*1000"), "dateTimeAsIso")
    dashboard.stat("Device log size", state("log_bytes"), "bytes")
    dashboard.stat("Pending records", state("(health->>'pending')::int"))
    dashboard.stat("Oldest buffered record", state("(health->>'oldest_seconds')::float8"), "s")
    dashboard.stat("Delivery failures since start", state("(health->>'upload_failures')::float8"))
    dashboard.stat("Dropped while spool full", state("(health->>'spool_dropped')::float8"))
    dashboard.panel("Command execution time", "timeseries", f"SELECT time,command AS metric,duration_ms AS value FROM mesh.command_sample WHERE {DEVICE} AND $__timeFilter(time) ORDER BY time", unit="ms")
    dashboard.panel("Command outcomes", "timeseries", f"""SELECT $__timeGroupAlias(time,$__interval),
        CASE WHEN parse_error IS NOT NULL THEN 'parse failure' ELSE status END AS metric,count(*) AS value
        FROM mesh.command_sample WHERE {DEVICE} AND $__timeFilter(time) GROUP BY 1,2 ORDER BY 1""")
    dashboard.panel("Pi CPU, memory and disk", "timeseries", health("cpu_pct","memory_pct","disk_pct"), unit="percent")
    dashboard.panel("Pi CPU temperature", "timeseries", health("cpu_temp_c"), unit="celsius")
    dashboard.panel("Pending spool and delivery failures", "timeseries", health("pending","spool_dropped","upload_failures"))
    dashboard.panel("Log continuity and parsing", "table", f"""SELECT time,transition,bytes,line_count,new_count,parse_errors,covered_from
        FROM mesh.log_snapshot WHERE {DEVICE} AND $__timeFilter(time) ORDER BY time DESC LIMIT 250""")
    dashboard.section("Radio inventory and public visibility")
    dashboard.panel("Our radios", "table", """SELECT host,model,name,public_key,firmware,role,serial_connected,
        last_contact,last_rx,last_tx,last_tx_request,buffer_gaps FROM mesh.radio_dashboard ORDER BY role,name""",
        width=24, description="Companion TX requests are recorded separately from confirmed on-air transmissions.")
    map_link = [{
        "matcher": {"id": "byName", "options": "Map entry"},
        "properties": [{"id": "links", "value": [
            {"title": "Open node on official map", "url": "${__value.raw}", "targetBlank": True},
        ]}],
    }]
    dashboard.panel("Repeater transmission, local reception and public evidence", "table", """SELECT
        (SELECT max(event_time) FROM mesh.packet WHERE """ + DEVICE + """ AND direction='TX' AND type_id=4)
            AS "Last repeater advert TX",
        a.received_at AS "Last local reception",a.route,a.relayed,a.hops,a.path,
        (SELECT max(e.received_at) FROM mesh.external_observation e WHERE e.public_key=d.public_key)
            AS "Last third-party observation",
        (SELECT count(DISTINCT e.observer_key) FROM mesh.external_observation e WHERE e.public_key=d.public_key
          HAVING count(*)>0) AS "Verified third-party observers",
        CASE WHEN m.present THEN 'Listed' WHEN m.present=false THEN 'Absent at check' ELSE 'Unknown' END AS "Map status",
        m.checked_at AS "Map checked",
        CASE WHEN m.present THEN 'https://map.meshcore.io/?public_key='||m.public_key END AS "Map entry"
        FROM mesh.radio_dashboard d
        LEFT JOIN LATERAL (SELECT * FROM mesh.local_reception_dashboard x WHERE x.public_key=d.public_key
                           ORDER BY received_at DESC LIMIT 1) a ON true
        LEFT JOIN mesh.map_registration m ON m.public_key=d.public_key
        WHERE d.""" + DEVICE, width=24, overrides=map_link)
    for signal, unit in (("rssi", "dBm"), ("snr", "dB")):
        dashboard.panel(f"Companion reception {signal.upper()} (reported)", "timeseries", f"""
            SELECT a.received_at AS time,a.receiver_key AS metric,a.{signal} AS value
            FROM mesh.local_reception_dashboard a JOIN mesh.radio_dashboard d USING(public_key)
            WHERE d.{DEVICE} AND $__timeFilter(a.received_at) ORDER BY time""", unit=unit, scatter=True)
    dashboard.panel("External integrations", "table", """SELECT service,enabled,eligible_infrastructure,
        nodes_submitted_30d,pending,last_success,failures,last_error,last_public_check,read_error
        FROM mesh.integration_dashboard ORDER BY service""", width=24)
    dashboard.panel("Discovered infrastructure", "table", """SELECT name,role,public_key,source,seen_at
        FROM mesh.infrastructure_registry ORDER BY seen_at DESC LIMIT 250""", width=24)
    dashboard.save()



def consumer():
    dashboard = Dashboard("MeshCore - Consumer", "meshcore-consumer", [
        query_var("repeater", "Repeater",
                  "SELECT name AS __text,device_id AS __value FROM mesh.radio_dashboard "
                  "WHERE role='repeater' ORDER BY name"),
    ])
    dashboard.data.update(time={"from": "now-7d/d", "to": "now"}, refresh="1m", annotations={"list": []})
    daily = f"""
        WITH bounds AS (
            SELECT {START} AS start_at,{END} AS end_at,
                   '1970-01-01 00:00:00+00'::timestamptz AS origin
        ), text_tx AS (
            SELECT date_bin(interval '24 hours',p.event_time,b.origin) AS day,count(*) AS total
            FROM mesh.packet p JOIN mesh.radio_dashboard d USING (device_id) CROSS JOIN bounds b
            WHERE p.{DEVICE} AND p.event_time>=b.start_at AND p.event_time<b.end_at AND p.direction='TX'
              AND (p.type_id=5 OR (p.type_id=2 AND upper(p.src_hash)<>upper(left(d.public_key,2))))
            GROUP BY 1
        )
        SELECT greatest(t.time,b.start_at) AS time,
               CASE WHEN m.total IS NOT NULL OR (t.coverage_pct>=100 AND t.time>=b.start_at)
                    THEN coalesce(m.total,0) END AS "Text packets"
        FROM bounds b
        CROSS JOIN LATERAL mesh.traffic(${{repeater:sqlstring}},
            date_bin(interval '24 hours',b.start_at,b.origin),b.end_at,86400) t
        LEFT JOIN text_tx m ON m.day=t.time
        ORDER BY time
    """
    dashboard.panel("Text messages via the repeater", "timeseries", daily, width=24, height=9,
                    description="Individual and group text packets relayed in each 24-hour UTC bucket. "
                                "A message may produce several packets. Repeater replies are excluded. "
                                "The current bucket and buckets with log gaps can be partial.",
                    options={"legend": {"showLegend": False}, "tooltip": {"mode": "single"}})
    dashboard.panels[-1]["fieldConfig"]["defaults"].update(
        decimals=0, min=0, color={"mode": "fixed", "fixedColor": "blue"},
        custom={"drawStyle": "bars", "barAlignment": 1, "fillOpacity": 85, "lineWidth": 0,
                "spanNulls": False, "axisLabel": "Text packets", "scaleDistribution": {"type": "linear"}},
    )

    captured_hops = """
        WITH captured AS MATERIALIZED (
            SELECT * FROM mesh.consumer_relay_hops WHERE $__timeFilter(received_at)
        )
    """
    repeater_paths = f"""
        , selected AS (
            SELECT DISTINCT h.ingest_id FROM captured h
            JOIN mesh.radio_dashboard d ON d.public_key=h.public_key
            WHERE h.hop>0 AND d.{DEVICE}
        )
    """
    through_repeater = captured_hops + repeater_paths
    resolved_links = captured_hops + """
        , relay_links AS (
            SELECT h.ingest_id,h.public_key AS source,n.public_key AS target,h.received_at
            FROM captured h JOIN captured n ON n.ingest_id=h.ingest_id AND n.hop=h.hop+1
            WHERE h.public_key<>n.public_key
        )
    """
    adjacent_links = resolved_links + repeater_paths + f"""
        , adjacent AS (
            SELECT l.*,d.public_key AS repeater_key
            FROM relay_links l JOIN selected s USING (ingest_id)
            JOIN mesh.radio_dashboard d ON d.{DEVICE} AND d.public_key IN (l.source,l.target)
        )
    """
    nodes = adjacent_links + f"""
        , one_hop AS (
            SELECT DISTINCT CASE WHEN source=repeater_key THEN target ELSE source END AS public_key
            FROM adjacent
        ), heard AS (
            SELECT a.public_key,bool_or(a.relayed IS FALSE) AS direct,bool_or(a.relayed IS TRUE) AS indirect
            FROM mesh.local_reception_dashboard a
            JOIN mesh.radio_dashboard d ON d.public_key=a.receiver_key
            WHERE $__timeFilter(a.received_at)
            GROUP BY a.public_key
        )
        SELECT c.public_key AS id,c.name AS title,c.latitude,c.longitude,c.role AS "Role",
            CASE WHEN d.device_id IS NOT NULL THEN 'Our repeater'
                 WHEN heard.direct THEN 'Direct reception'
                 WHEN one_hop.public_key IS NOT NULL THEN 'Inferred one-hop'
                 WHEN heard.indirect THEN 'Relayed reception'
                 ELSE 'Unclassified' END AS "Contact",
            c.received_at AS "Location last heard"
        FROM mesh.consumer_contacts c
        LEFT JOIN mesh.radio_dashboard d ON d.public_key=c.public_key AND d.{DEVICE}
        LEFT JOIN one_hop ON one_hop.public_key=c.public_key
        LEFT JOIN heard ON heard.public_key=c.public_key
        ORDER BY c.name
    """
    edges = resolved_links + """
        SELECT l.source||':'||l.target AS id,l.source,l.target,count(*) AS "Observations"
        FROM relay_links l
        JOIN mesh.consumer_contacts a ON a.public_key=l.source
        JOIN mesh.consumer_contacts b ON b.public_key=l.target
        GROUP BY l.source,l.target ORDER BY count(*) DESC
    """
    contact_colors = {
        "Our repeater": "orange", "Direct reception": "green", "Inferred one-hop": "purple",
        "Relayed reception": "blue", "Unclassified": "gray",
    }
    dashboard.panel("", "text", width=24, height=2, options={"mode": "markdown", "content":
        "🟠 Our repeater　·　🟢 Direct reception　·　🟣 Inferred one-hop　·　🔵 Relayed reception　·　⚪ Unclassified"})
    dashboard.panels[-1].update(id=4, transparent=True)
    coordinates = {"mode": "coords", "latitude": "latitude", "longitude": "longitude"}
    dashboard.panel("Contacts and relay paths", "geomap", width=24, height=17,
                    description="Pins show the latest locations advertised to our radios. Colors use the selected "
                                "time range. Direct means our radio heard an advertisement with no relays. "
                                "An inferred one-hop link comes from adjacent key prefixes in a relay path. "
                                "Arrows show consecutive, located hops from every route our radios heard in the selected time range.",
                    options={
                        "view": {"id": "coords", "lat": 51.77, "lon": -0.02, "zoom": 9},
                        "basemap": {"name": "OpenStreetMap", "type": "osm-standard", "config": {}},
                        "controls": {"showZoom": True, "showAttribution": True, "showScale": True,
                                     "mouseWheelZoom": False},
                        "tooltip": {"mode": "details"},
                        "layers": [
                            {"name": "Contacts and observed relay hops", "type": "network", "tooltip": True,
                             "location": coordinates, "config": {
                                 "showLegend": False, "arrow": 1,
                                 "style": {"size": {"fixed": 7}, "color": {"fixed": "gray", "field": "Contact"},
                                           "opacity": 0.95},
                                 "edgeStyle": {"size": {"fixed": 2}, "color": {"fixed": "blue"}, "opacity": 0.8},
                             }},
                        ],
                    }, overrides=[{
                        "matcher": {"id": "byName", "options": "Contact"},
                        "properties": [{"id": "mappings", "value": [{"type": "value", "options": {
                            label: {"text": label, "color": color, "index": index}
                            for index, (label, color) in enumerate(contact_colors.items())
                        }}]}],
                    }])
    dashboard.panels[-1].update(id=2, datasource=SOURCE,
                                targets=[target(nodes, "table", "nodes"), target(edges, "table", "edges")])
    dashboard.panel("First hops beside our repeater", "table", adjacent_links + """
        , observations AS (
            SELECT source,target,count(*) AS sightings,max(received_at) AS heard_at
            FROM adjacent GROUP BY source,target
        )
        SELECT a.name AS "From",b.name AS "To",
            2*6371.0088*asin(least(1.0,sqrt(
                power(sin(radians(b.latitude-a.latitude)/2),2)
                + cos(radians(a.latitude))*cos(radians(b.latitude))
                * power(sin(radians(b.longitude-a.longitude)/2),2)
            ))) AS "Distance (km)",
            l.sightings AS "Sightings",l.heard_at AS "Last heard"
        FROM observations l
        JOIN mesh.consumer_contacts a ON a.public_key=l.source
        JOIN mesh.consumer_contacts b ON b.public_key=l.target
        ORDER BY "Distance (km)" DESC,l.heard_at DESC LIMIT 50
    """, width=24, height=6,
                    description="Longest resolved links immediately into or out of our repeater. Distances are "
                                "straight lines between the latest advertised positions. Hop identities are inferred "
                                "from key prefixes and sightings count received advertisements.",
                    overrides=[{"matcher": {"id": "byName", "options": "Distance (km)"},
                                "properties": [{"id": "decimals", "value": 1}]}])
    dashboard.panels[-1]["id"] = 5
    dashboard.panel("Recent advertisement paths via our repeater", "table", through_repeater + """
        , paths AS (
            SELECT coalesce(h.origin_name,min(h.label) FILTER (WHERE h.hop=0)) AS origin,
                   h.hops,string_agg(h.label,' → ' ORDER BY h.hop) FILTER (WHERE h.hop>0) AS relays,
                   h.received_at
            FROM selected s JOIN captured h USING (ingest_id)
            GROUP BY h.ingest_id,h.origin_name,h.hops,h.received_at
        )
        SELECT origin AS "From",relays AS "Relay path",hops AS "Hops",max(received_at) AS "Last heard"
        FROM paths GROUP BY origin,relays,hops ORDER BY max(received_at) DESC LIMIT 50
    """, width=24, height=10,
                    description="Routes from verified node advertisements heard by our receivers. "
                                "Channel message paths are recorded separately in the receiver log. "
                                "# marks an unresolved hop prefix.",
                    options={"maxRowHeight": 90}, overrides=[
                        {"matcher": {"id": "byName", "options": column},
                         "properties": [{"id": "custom.width", "value": width}]}
                        for column, width in (("From", 190), ("Hops", 70), ("Last heard", 175))
                    ] + [{"matcher": {"id": "byName", "options": "Relay path"},
                         "properties": [{"id": "custom.wrapText", "value": True}]}])
    dashboard.panels[-1]["id"] = 3
    dashboard.save()

def placement():
    dashboard = Dashboard("MeshCore — Coverage and Placement Analysis", "meshcore-placement", [
        query_var("repeater", "Repeater", "SELECT display_name AS __text,id AS __value FROM mesh.device WHERE profile<>'usb-companion' ORDER BY display_name"),
        query_var("baseline", "Baseline", f"SELECT 'None' AS __text,'none' AS __value UNION SELECT label || ' · ' || to_char(started_at AT TIME ZONE 'Europe/London','DD Mon HH24:MI'),id::text FROM mesh.placement WHERE {DEVICE}", ('None','none')),
    ])
    dashboard.panel("Reading this dashboard", "text", width=24, height=3, options={"mode":"markdown", "content":
        "Rates use the duration of contiguous, parseable log coverage inside each test. "
        "Traffic volume varies with mesh activity. Compare signal distributions, observation counts, antennas and coverage together."})
    where = f"{DEVICE} AND started_at<={END} AND ends_at>={START}"
    dashboard.panel("Test sessions", "table", f"""SELECT label,antenna,height_m,started_at,ended_at,
        round(test_seconds/3600,2) AS "Duration h",round(availability_pct,1) AS "Available %",
        round(rx_per_covered_hour,2) AS "RX / covered h",round(tx_per_covered_hour,2) AS "TX / covered h",
        rx,tx,receive_errors,neighbors,adverts,notes FROM mesh.placement_metrics WHERE {where} ORDER BY started_at DESC""", width=24,height=9)
    dashboard.panel("Compared with baseline", "table", f"""SELECT p.label,p.started_at,p.rssi_p10,p.rssi_median,p.rssi_p90,p.rssi_best,
        p.snr_median,p.snr_best,p.rssi_median-b.rssi_median AS "Median RSSI Δ dB",
        p.snr_median-b.snr_median AS "Median SNR Δ dB"
        FROM mesh.placement_metrics p LEFT JOIN mesh.placement_metrics b
          ON b.id::text=${{baseline:sqlstring}} AND b.device_id=p.device_id
        WHERE p.{DEVICE} AND p.started_at<={END} AND p.ends_at>={START} ORDER BY p.started_at DESC""", width=24,height=8)
    for field,unit in (("rssi","dBm"),("snr","dB")):
        dashboard.panel(f"{field.upper()} distribution by session", "histogram",
            f"""SELECT packet.event_time AS time,p.label || ' · ' || to_char(p.started_at AT TIME ZONE 'Europe/London','DD Mon HH24:MI') AS metric,
             packet.{field} AS value FROM mesh.placement p JOIN mesh.packet packet ON p.device_id=packet.device_id
             AND packet.event_time>=p.started_at AND packet.event_time<coalesce(p.ended_at,now())
             WHERE p.{DEVICE} AND $__timeFilter(packet.event_time) AND packet.direction='RX' AND packet.{field} IS NOT NULL
             AND EXISTS(SELECT 1 FROM mesh.log_snapshot l WHERE l.device_id=p.device_id
                     AND packet.event_time>=l.covered_from AND packet.event_time<l.time
                     AND l.time<packet.event_time+interval '3 hours')
             ORDER BY time""",unit=unit)
    dashboard.panel("Traffic per covered hour", "barchart", f"""SELECT label || ' · ' || to_char(started_at,'DD Mon HH24:MI') AS test,
        rx_per_covered_hour AS "RX",tx_per_covered_hour AS "TX" FROM mesh.placement_metrics WHERE {where} ORDER BY started_at""")
    dashboard.panel("Telemetry availability", "barchart",
        f"""SELECT label || ' · ' || to_char(started_at,'DD Mon HH24:MI') AS test,availability_pct
        FROM mesh.placement_metrics WHERE {where} ORDER BY started_at""", unit="percent")
    dashboard.save()


def neighbours():
    all_values = ("All", "$__all")
    dashboard = Dashboard("MeshCore – Neighbour Observability", "meshcore-neighbours", [
        query_var("repeater", "Receiver", REPEATER_QUERY, all_values, True),
        query_var("peer", "Neighbour", """SELECT DISTINCT coalesce(name || ' · ', '') || prefix AS __text,
            prefix AS __value FROM mesh.neighbor_identity ORDER BY 1""", all_values, True),
        query_var("experiment", "Experiment", """SELECT 'Unassigned' AS __text,'none' AS __value UNION ALL
            SELECT device_id || ' · ' || label || ' · ' || to_char(started_at,'DD Mon HH24:MI'),id::text
            FROM mesh.placement ORDER BY 1""", all_values, True),
        option_var("collection", "Observations", ["All", "Passive", "Active"]),
    ], compare_repeaters=True)
    mode = "${collection:sqlstring}"
    peer = "prefix IN (${peer:sqlstring})"
    experiments = "ARRAY[${experiment:sqlstring}]::text[]"
    placed = f"coalesce(placement_id::text,'none')=ANY({experiments})"
    period = f"time>={START} AND time<{END}"
    history = f"""SELECT h.*,coalesce(n.name,h.prefix) || ' · ' || h.device_id AS series
        FROM mesh.neighbor_history h JOIN mesh.neighbor_identity n USING(device_id,prefix)
        WHERE {OBS_DEVICE} AND {peer} AND {placed} AND ({mode}='All' OR collection={mode})"""
    heard = f"({history} AND {period}) h"
    cycles = f"""(SELECT * FROM mesh.discovery_history WHERE ({OBS_DEVICE} OR device_id IS NULL) AND {placed}
        AND {period} AND {mode}<>'Passive') d"""
    attempts = f"""(SELECT * FROM mesh.neighbor_attempt WHERE {OBS_DEVICE} AND {placed}
        AND {peer} AND {period} AND {mode}<>'Passive') a"""
    summary = f"""(SELECT s.* FROM {OBS_DEVICES} r CROSS JOIN LATERAL
        mesh.neighbor_summary(r.device_id,{START},{END},{mode},{experiments}) s WHERE s.{peer}
        AND (s.receptions>0 OR s.eligible>0 OR EXISTS (
            SELECT 1 FROM mesh.placement p WHERE p.device_id=s.device_id AND p.id::text=ANY({experiments})
              AND p.started_at<{END} AND coalesce(p.ended_at,{END})>{START})
            OR 'none'=ANY({experiments})) ) s"""
    evidence = ("Active associates a hearing with a discovery window. Probable replies may include adverts. "
                "Passive counts changes outside monitored windows. Stock CLI omits response tags and peer SNR. "
                "Null confirmation means unavailable. A silent peer may be rate limited.")
    dashboard.section("Summary")
    dashboard.stat("Listed at range end", f"SELECT count(*) FILTER(WHERE visibility='listed') FROM {summary}",
                   description="Fresh USB table membership at range end across selected receivers. Entries may be old.")
    for hours in (1, 6, 24):
        dashboard.stat(f"Heard · {hours}h", f"""SELECT count(DISTINCT prefix) FROM ({history}
            AND time>={END}-interval '{hours} hours' AND time<{END}) heard""")
    dashboard.stat("Confirmed two-way", f"SELECT sum(confirmed) FROM {summary}", description=evidence)
    dashboard.stat("Probable replies", f"SELECT sum(probable) FROM {summary}", description=evidence)
    for label, order in (("Strongest", "DESC"), ("Weakest", "ASC")):
        dashboard.stat(label, f"""SELECT coalesce(name,prefix) || '  ' || latest_snr || ' dB' AS peer
            FROM {summary} WHERE latest_snr IS NOT NULL ORDER BY latest_snr {order} LIMIT 1""",
            description="Latest distinct hearing per neighbour in range.")
    dashboard.stat("Since covered TX", f"""SELECT extract(epoch FROM {END}-max(requested_at))
        FROM mesh.discovery_history WHERE eligible AND {OBS_DEVICE} AND {placed} AND time<{END}
        AND {mode}<>'Passive'""", "s", "Successful cycle requires logged transmission and coverage.")
    dashboard.stat("Requests issued", f"SELECT count(requested_at) FROM {cycles}", description="USB submissions, including uncertain TX.")
    dashboard.stat("Skipped", f"SELECT count(*) FROM {cycles} WHERE outcome='skipped'")
    dashboard.stat("Monitor now", """SELECT CASE WHEN NOT enabled THEN 'Disabled'
        WHEN next_due<now()-interval '90 seconds' THEN 'Overdue'
        WHEN last_grant>now()-interval '2 minutes' THEN 'Collecting'
        WHEN last_success IS NULL OR last_success<last_grant OR EXISTS (
            SELECT 1 FROM mesh.discovery_history WHERE time>last_success AND outcome='skipped')
            THEN 'Check coverage'
        ELSE interval_minutes || ' min' END AS schedule FROM mesh.discovery_health""")
    for panel in dashboard.panels:
        if panel["type"] == "stat":
            panel.setdefault("fieldConfig", {"defaults": {}})["defaults"]["noValue"] = "Unavailable"
            panel["options"]["reduceOptions"]["fields"] = "/.*/"
            panel["options"]["textMode"] = "value"

    dashboard.section("Neighbour inventory")
    dashboard.panel("Heard and listed", "table", f"""SELECT coalesce(name,prefix) AS neighbour,prefix,
        visibility,latest_snr AS "Latest dB",last_heard,extract(epoch FROM {END}-last_heard)::bigint AS "Age s",
        device_id AS receiver,first_seen,median_snr,best_snr,worst_snr,receptions,confirmed,eligible,
        confirmed_pct AS "Confirmed %",probable,probable_pct AS "Probable %",ambiguous
        FROM {summary} ORDER BY last_heard DESC NULLS LAST""", width=24, height=8,
        description="Lifetime first scan and range statistics. Visibility uses the latest scan within 150 seconds. "+evidence)
    states = [("missing telemetry","dark-gray"),("no recent observation","light-blue"),
              ("passive scan","blue"),("confirmed passive","purple"),("probable active","yellow"),
              ("confirmed active","green"),("no observed response","orange"),("unknown","gray")]
    choices = " ".join(f"WHEN '{label}' THEN {i}" for i,(label,_) in enumerate(states))
    dashboard.panel("Visibility by neighbour", "state-timeline", f"""
        SELECT v.time, coalesce(n.name,n.prefix) || ' · ' || v.device_id AS metric,
               CASE v.state {choices} END AS value
        FROM {OBS_DEVICES} r CROSS JOIN LATERAL mesh.neighbor_visibility(r.device_id,{START},{END},
            greatest(300,ceil(extract(epoch FROM {END}-{START})/1000)::int),{mode}) v
        JOIN mesh.neighbor_identity n ON n.device_id=v.device_id AND n.prefix=v.prefix
        LEFT JOIN LATERAL (SELECT id FROM mesh.placement WHERE device_id=v.device_id AND started_at<=v.time
            AND (ended_at IS NULL OR ended_at>v.time) ORDER BY started_at DESC LIMIT 1) p ON true
        WHERE v.{peer} AND coalesce(p.id::text,'none')=ANY({experiments}) ORDER BY 1,2""",
        width=24, height=10, description="Five-minute or wider bins. A scan establishes partial coverage. "
        "No observed response applies only to covered probes. "+evidence,
        options={"mergeValues":True,"showValue":"never","rowHeight":0.8,"legend":{"showLegend":True,"placement":"bottom"}})
    dashboard.panels[-1]["fieldConfig"] = {"defaults":{"color":{"mode":"thresholds"},"mappings":[{
        "type":"value","options":{str(i):{"text":label,"color":color,"index":i}
                                 for i,(label,color) in enumerate(states)}}]}}
    dashboard.section("Signal quality")
    dashboard.panel("SNR per hearing", "timeseries", f"SELECT time,series AS metric,snr AS value FROM {heard} ORDER BY 1",
                    unit="dB", scatter=True, description=evidence)
    dashboard.panel("Rolling one-hour median SNR", "timeseries", f"""WITH samples AS ({history}
        AND time>={START}-interval '1 hour' AND time<{END})
        SELECT h.time,h.series AS metric,(SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY s.snr)
        FROM samples s WHERE s.device_id=h.device_id AND s.prefix=h.prefix
          AND s.time BETWEEN h.time-interval '1 hour' AND h.time) AS value
        FROM samples h WHERE h.time>={START} ORDER BY 1""", unit="dB", scatter=True)
    dashboard.panel("SNR distribution by neighbour", "histogram",
                    f"SELECT time,series AS metric,snr AS value FROM {heard} ORDER BY 1", unit="dB")
    dashboard.panel("SNR and nearest preceding noise floor", "table", f"""
        SELECT h.time,h.series,h.snr AS "SNR dB",noise.dbm AS "Noise dBm" FROM {heard}
        LEFT JOIN LATERAL (SELECT (value->>'noise_floor')::float8 AS dbm FROM mesh.stat
            WHERE device_id=h.device_id AND command='stats-radio' AND time BETWEEN h.time-interval '90 seconds'
            AND h.time ORDER BY time DESC LIMIT 1) noise ON true ORDER BY h.time DESC LIMIT 1000""",
        description="Noise sample within 90 seconds before estimated hearing, at most 1,000 recent rows.")
    dashboard.panel("Control RX signal · unassigned", "timeseries", f"""
        SELECT (p->>'event_time')::timestamptz AS time,device_id AS metric,(p->>'rssi')::float8 AS value
        FROM {cycles} CROSS JOIN LATERAL jsonb_array_elements(packets) p WHERE p->>'direction'='RX'
        AND p->>'length'='40' ORDER BY 1""", unit="dBm", scatter=True,
        description="Response-shaped control RX on radio clock. The firmware log omits sender and request tag.")
    dashboard.panel("Link measurements", "table", f"""SELECT time,series,snr AS "Inbound dB",
        outbound_snr AS "Outbound dB",rssi AS "Peer RSSI dBm",latency_ms,origin FROM {heard}
        ORDER BY time DESC LIMIT 500""", description="Stock table exposes inbound SNR only. Blank fields are unavailable.")
    dashboard.section("Reliability")
    dashboard.panel("Eligible probe yield by neighbour", "table", f"""
        SELECT device_id,prefix,w.hours,count(*) AS attempts,count(*) FILTER(WHERE probable) AS probable,
           round(100.0*count(*) FILTER(WHERE probable)/count(*),1) AS "Probable %",
           CASE WHEN count(confirmed)=count(*) THEN
             round(100.0*count(*) FILTER(WHERE confirmed)/count(*),1) END AS "Confirmed %"
        FROM {attempts} CROSS JOIN (VALUES(1),(6),(24)) w(hours)
        WHERE eligible AND time>={END}-w.hours*interval '1 hour' GROUP BY 1,2,3 ORDER BY 1,2,3""",
        description="Trailing windows clipped to selected range. "+evidence)
    dashboard.panel("Distinct probable responders per probe", "timeseries", f"""
        SELECT time,device_id AS metric,count(DISTINCT prefix) FILTER(WHERE probable) AS value
        FROM {attempts} WHERE eligible GROUP BY 1,2 ORDER BY 1""", scatter=True, description=evidence)
    dashboard.panel("Longest gap between distinct hearings", "table",
        f"SELECT device_id,name,prefix,longest_gap_seconds FROM {summary} ORDER BY longest_gap_seconds DESC NULLS LAST",
        description="Estimated table updates. Gaps include possible collection outages.")
    dashboard.panel("Discovery TX overhead per hour", "timeseries", f"""SELECT date_trunc('hour',time) AS time,
        device_id AS metric,sum(request_ms) AS value FROM {cycles} WHERE tx_observed GROUP BY 1,2 ORDER BY 1""",
        unit="ms", description="Estimated LoRa airtime of logged local requests only.", scatter=True)
    dashboard.panel("Discovery log and collection coverage", "table", f"""SELECT time,device_id,outcome,reason,
        tx_observed,eligible,scans,max_gap_seconds,log_covered,tx_seconds AS "TX s · hour upper estimate",
        duty_pct,noise_dbm,experiment,id FROM {cycles} ORDER BY time DESC LIMIT 500""", width=24,
        description="Latest 500 cycles. CLI acknowledgement alone cannot establish a transmission.")
    dashboard.section("Experiment comparison")
    dashboard.panel("Receiver and placement", "table", f"""
        WITH observations AS (SELECT device_id,placement_id,experiment,antenna,series,prefix,count(*) AS hearings,
             percentile_cont(0.5) WITHIN GROUP(ORDER BY snr) AS median_snr,min(snr) AS worst,max(snr) AS best
             FROM {heard} GROUP BY 1,2,3,4,5,6),
        probes AS (SELECT device_id,placement_id,experiment,prefix,count(*) AS eligible,
             count(*) FILTER(WHERE probable) AS probable FROM {attempts} WHERE eligible GROUP BY 1,2,3,4)
        SELECT coalesce(o.device_id,p.device_id) AS receiver,coalesce(o.experiment,p.experiment,'Unassigned') AS experiment,
            coalesce(o.prefix,p.prefix) AS prefix,o.antenna,o.hearings,o.median_snr,o.worst,o.best,p.eligible,p.probable,
            round(100.0*p.probable/nullif(p.eligible,0),1) AS "Probable %"
        FROM observations o FULL JOIN probes p ON o.device_id=p.device_id AND o.prefix=p.prefix
          AND coalesce(o.placement_id::text,'none')=coalesce(p.placement_id::text,'none') ORDER BY 1,2,3""",
        width=24,description="Record each trial as a placement. Signal statistics use distinct hearings. "+evidence)
    dashboard.panel("Packet rates excluding discovery shapes", "table", f"""
        SELECT p.device_id,p.label,p.antenna,p.started_at,p.ends_at,p.availability_pct,
            round((p.rx_covered-x.rx)*3600.0/nullif(p.valid_seconds,0),2) AS "RX / covered h",
            round((p.tx_covered-x.tx)*3600.0/nullif(p.valid_seconds,0),2) AS "TX / covered h",
            x.rx AS "Excluded RX",x.tx AS "Excluded TX"
        FROM mesh.placement_metrics p CROSS JOIN LATERAL (
            SELECT count(*) FILTER(WHERE direction='RX') AS rx,count(*) FILTER(WHERE direction='TX') AS tx
            FROM mesh.discovery_packet d WHERE d.device_id=p.device_id AND d.event_time>=p.started_at
              AND d.event_time<p.ends_at AND EXISTS (SELECT 1 FROM mesh.log_snapshot s WHERE s.device_id=p.device_id
                  AND d.event_time>=s.covered_from AND d.event_time<s.time AND s.time<d.event_time+interval '3 hours')
        ) x WHERE p.{OBS_DEVICE} AND p.started_at<{END} AND p.ends_at>{START} AND p.id::text=ANY({experiments})
        ORDER BY p.started_at DESC""", width=24,
        description="Whole sessions intersecting the range. Excludes all 12/40 byte direct control candidates, "
                    "including other nodes’ discovery traffic. General packet counters include all traffic.")
    dashboard.save()


if __name__ == "__main__":
    neighbours()
    observability()
    placement()
    consumer()
