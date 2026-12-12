"""Generate Grafana file-provisioned rule definitions."""

import json
from pathlib import Path

from build import SOURCE, target

FOLDER = "MeshCore"
FOLDER_UID = "meshcore"
RULES = [
    ("repeater-unavailable", "Repeater telemetry unavailable", "1m",
     "EXISTS(SELECT 1 FROM mesh.radio_dashboard d WHERE d.device_id=a.device_id AND d.role='repeater') "
     "AND a.last_contact>now()-interval '2 minutes' AND (a.last_core IS NULL OR a.last_core<now()-interval '2 minutes')"),
    ("collector-unavailable", "Collector unavailable", "2m",
     "a.last_contact IS NOT NULL AND a.last_contact<now()-interval '2 minutes'"),
    ("usb", "USB serial disconnected", "2m",
     "a.health_at>now()-interval '2 minutes' AND (a.health->>'serial_connected')::boolean=false"),
    ("battery-low", "Battery voltage low", "10m",
     "a.last_core>now()-interval '2 minutes' AND a.battery_v>0 AND a.battery_v<a.battery_low_v"),
    ("battery-decline", "Battery voltage declining", "20m",
     """a.last_core>now()-interval '2 minutes' AND EXISTS(
        SELECT 1 FROM mesh.stat s WHERE s.device_id=a.device_id AND command='stats-core' AND time>now()-interval '90 minutes'
        HAVING count(*)>=30 AND max(time)-min(time)>=interval '45 minutes'
        AND regr_slope((value->>'battery_v')::float8,extract(epoch FROM time)::float8)*3600<-a.decline_v_per_hour)"""),
    ("reboot", "Repeater reboot detected", "0s",
     "EXISTS(SELECT 1 FROM mesh.event e WHERE e.device_id=a.device_id AND kind='device_reboot' AND time>now()-interval '5 minutes')"),
    ("device-errors", "New device error flags", "0s",
     "EXISTS(SELECT 1 FROM mesh.event e WHERE e.device_id=a.device_id AND kind='new_device_errors' AND time>now()-interval '5 minutes')"),
    ("queue", "Sustained TX queue buildup", "5m",
     "a.last_core>now()-interval '2 minutes' AND a.queue_len>=a.queue_depth"),
    ("rx-errors", "Elevated driver receive error rate", "5m",
     """EXISTS(SELECT 1 FROM mesh.stat_delta s WHERE s.device_id=a.device_id AND command='stats-packets'
        AND since>=now()-interval '15 minutes' AND time>=now()-interval '15 minutes'
        HAVING sum((delta->>'recv')::bigint+(delta->>'recv_errors')::bigint)>=a.rx_min_samples
        AND 100.0*sum((delta->>'recv_errors')::bigint)/
        nullif(sum((delta->>'recv')::bigint+(delta->>'recv_errors')::bigint),0)>=a.rx_error_pct)"""),
    ("airtime", "TX airtime approaching configured reference", "10m",
     """EXISTS(SELECT 1 FROM mesh.airtime(a.device_id,now(),now(),60) w WHERE window_seconds=3600
        AND w.tx_pct>=a.tx_limit_pct*0.8)"""),
    ("buffer", "Collector buffer growing", "5m",
     """a.health_at>now()-interval '2 minutes' AND (a.health->>'oldest_seconds')::float8>180
        AND EXISTS(SELECT 1 FROM mesh.status s JOIN mesh.collector_health h USING(collector_id)
        WHERE s.device_id=a.device_id AND h.time>now()-interval '10 minutes'
        HAVING count(*)>=3 AND regr_slope((h.value->>'pending')::float8,extract(epoch FROM h.time)::float8)>0)"""),
    ("log", "Repeated log retrieval or parsing failures", "2m",
     """(SELECT count(*) FROM mesh.command_sample c WHERE c.device_id=a.device_id
          AND c.time>now()-interval '10 minutes'
          AND ((c.command='log' AND c.status NOT IN ('complete','serial_backoff')) OR c.parse_error IS NOT NULL))>=3
        OR EXISTS(SELECT 1 FROM mesh.event e WHERE e.device_id=a.device_id
          AND time>now()-interval '10 minutes' AND kind IN ('log_discontinuous','log_empty','log_truncated'))"""),
    ("log-capacity", "Device packet log approaching flash capacity", "5m",
     "a.last_full_log>now()-interval '2 hours' AND a.log_bytes>=a.log_warning_bytes"),
    ("clock", "Device clock out of sync", "10m",
     "a.last_core>now()-interval '2 minutes' AND abs(a.last_skew_seconds)>a.clock_skew_seconds"),
]


def rule(key, title, duration, query, storage=False):
    expression = {"type": "__expr__", "uid": "__expr__"}
    return {
        "uid": f"meshcore-{key}", "title": title, "condition": "C", "for": duration,
        "noDataState": "Alerting" if storage else "OK", "execErrState": "Alerting" if storage else "OK",
        "annotations": {"summary": title}, "labels": {"service": "meshcore", "severity": "warning"},
        "data": [
            {"refId": "A", "relativeTimeRange": {"from": 600, "to": 0}, "datasourceUid": SOURCE["uid"],
             "model": {**target(query), "intervalMs": 60000, "maxDataPoints": 100}},
            {"refId": "B", "relativeTimeRange": {"from": 0, "to": 0}, "datasourceUid": "__expr__",
             "model": {"refId": "B", "type": "reduce", "expression": "A", "reducer": "last", "datasource": expression}},
            {"refId": "C", "relativeTimeRange": {"from": 0, "to": 0}, "datasourceUid": "__expr__",
             "model": {"refId": "C", "type": "threshold", "expression": "B", "datasource": expression,
                       "conditions": [{"evaluator": {"params": [0.5], "type": "gt"},
                                       "operator": {"type": "and"}, "reducer": {"type": "last"},
                                       "query": {"params": ["C"]}, "type": "query"}]}},
        ],
    }


def generate():
    rules = [rule(key, title, duration, f"""SELECT now() AS time,a.device_id AS device,
         CASE WHEN {check} THEN 1.0 ELSE 0.0 END::float8 AS value
         FROM mesh.alert_status a ORDER BY time""") for key,title,duration,check in RULES]
    rules.append(rule("storage", "Central storage or processing unavailable", "3m",
                      "SELECT now() AS time, CASE WHEN oldest_seconds>180 THEN 1.0 ELSE 0.0 END::float8 AS value FROM mesh.processing_health", storage=True))
    rules.append(rule("companion-usb", "Companion USB connection unavailable", "2m",
                      "SELECT now() AS time,device_id AS device,"
                      "CASE WHEN last_contact>now()-interval '2 minutes' AND serial_connected=false "
                      "THEN 1.0 ELSE 0.0 END::float8 AS value FROM mesh.radio_dashboard WHERE role='companion'"))
    rules.append(rule("publication", "External MeshCore publication failing", "5m",
                      "SELECT now() AS time,service,CASE WHEN enabled AND last_error IS NOT NULL "
                      "THEN 1.0 ELSE 0.0 END::float8 AS value FROM mesh.integration_dashboard"))
    config = {"apiVersion": 1, "groups": [{"orgId": 1, "name": "MeshCore",
              "folder": FOLDER, "interval": "1m", "rules": rules}]}
    (Path(__file__).parent/"meshcore-alerts.json").write_text(json.dumps(config,indent=2)+"\n")


if __name__ == "__main__":
    generate()
