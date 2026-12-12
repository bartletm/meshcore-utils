CREATE INDEX raw_retention ON mesh.raw_response (accepted_at) WHERE processed_at IS NOT NULL;
CREATE INDEX raw_by_receipt ON mesh.raw_response (collector_id,delivery_id);
CREATE INDEX neighbor_scan_time ON mesh.neighbor_scan (time);
CREATE INDEX observation_time ON mesh.neighbor_observation (time);
CREATE INDEX command_retention ON mesh.command_sample (time);
CREATE INDEX snapshot_retention ON mesh.log_snapshot (time);
CREATE INDEX event_retention ON mesh.event (time);
CREATE TABLE mesh.packet_hourly (
    device_id text NOT NULL REFERENCES mesh.device,
    time timestamptz NOT NULL,
    direction text NOT NULL,
    type_id smallint NOT NULL,
    route text NOT NULL,
    count bigint NOT NULL,
    bytes bigint NOT NULL,
    PRIMARY KEY (device_id,time,direction,type_id,route)
);
CREATE INDEX packet_hourly_retention ON mesh.packet_hourly (time);

CREATE VIEW mesh.neighbor_current AS
SELECT n.*, recent.time AS table_observed_at, n.last_seen=recent.time AS in_current_table
FROM mesh.neighbor n
LEFT JOIN LATERAL (
    SELECT time FROM mesh.neighbor_scan s WHERE s.device_id=n.device_id
    ORDER BY time DESC, ingest_id DESC LIMIT 1
) recent ON true;

CREATE VIEW mesh.status AS
SELECT d.id AS device_id,d.display_name,c.id AS collector_id,d.last_core,d.uptime,
    core.value->>'battery_v' AS battery_v, core.value->>'queue_len' AS queue_len,
    core.value->'error_flags' AS error_flags,
    inventory.value AS firmware, c.last_contact,
    CASE WHEN d.last_core IS NULL THEN 'Unknown'
         WHEN d.last_core>now()-interval '2 minutes' THEN 'Online'
         WHEN c.last_contact>now()-interval '2 minutes' THEN 'Unavailable'
         ELSE 'Unknown' END AS repeater_status,
    CASE WHEN c.last_contact IS NULL THEN 'Unknown' WHEN c.last_contact>now()-interval '2 minutes'
         THEN 'Online' ELSE 'Offline' END AS collector_status,
    health.time AS health_at, health.value AS health,
    neighbors.count AS neighbor_count, neighbors.time AS neighbors_at,
    log.time AS last_full_log, log.bytes AS log_bytes, log.transition AS log_transition,
    d.last_skew_seconds
FROM mesh.device d JOIN mesh.collector c ON c.device_id=d.id AND c.enabled
LEFT JOIN LATERAL (
    SELECT value FROM mesh.stat s WHERE s.device_id=d.id AND command='stats-core'
    ORDER BY time DESC, ingest_id DESC LIMIT 1
) core ON true
LEFT JOIN LATERAL (
    SELECT time,value FROM mesh.collector_health h WHERE h.collector_id=c.id ORDER BY time DESC,ingest_id DESC LIMIT 1
) health ON true
LEFT JOIN LATERAL (
    SELECT time,count FROM mesh.neighbor_scan n WHERE n.device_id=d.id ORDER BY time DESC,ingest_id DESC LIMIT 1
) neighbors ON true
LEFT JOIN LATERAL (
    SELECT time,bytes,transition FROM mesh.log_snapshot l WHERE l.device_id=d.id ORDER BY time DESC,ingest_id DESC LIMIT 1
) log ON true
LEFT JOIN mesh.inventory inventory ON inventory.device_id=d.id AND inventory.command='ver';

CREATE VIEW mesh.stat_delta AS
SELECT *, extract(epoch FROM time-since) AS duration_seconds
FROM mesh.stat WHERE since IS NOT NULL AND delta <> '{}'::jsonb;

CREATE FUNCTION mesh.airtime(device text, start_at timestamptz, end_at timestamptz, step_seconds int)
RETURNS TABLE("time" timestamptz, window_seconds int, coverage_pct double precision, tx_seconds double precision,
    rx_seconds double precision, tx_pct double precision, rx_pct double precision)
LANGUAGE sql STABLE AS $$
SELECT b.time, w.seconds, (100*a.covered/w.seconds)::double precision,
    CASE WHEN a.covered>=w.seconds*0.75 THEN a.tx END,
    CASE WHEN a.covered>=w.seconds*0.75 THEN a.rx END,
    CASE WHEN a.covered>=w.seconds*0.75 THEN 100*a.tx/nullif(a.covered,0) END,
    CASE WHEN a.covered>=w.seconds*0.75 THEN 100*a.rx/nullif(a.covered,0) END
FROM generate_series(start_at,end_at,greatest(step_seconds,30)*interval '1 second') b(time)
CROSS JOIN (VALUES (60),(300),(3600),(86400)) w(seconds)
CROSS JOIN LATERAL (
    SELECT sum(o.seconds) AS covered,
        sum((s.delta->>'tx_air_secs')::double precision * o.seconds/s.duration_seconds) AS tx,
        sum((s.delta->>'rx_air_secs')::double precision * o.seconds/s.duration_seconds) AS rx
    FROM mesh.stat_delta s
    CROSS JOIN LATERAL (
        SELECT extract(epoch FROM least(s.time,b.time)-greatest(s.since,b.time-w.seconds*interval '1 second')) AS seconds
    ) o
    WHERE s.device_id=device AND s.command='stats-radio'
      AND s.time>b.time-w.seconds*interval '1 second' AND s.time<=b.time+interval '3 minutes'
      AND s.since<b.time AND s.duration_seconds BETWEEN 1 AND 180
) a
$$;

CREATE FUNCTION mesh.traffic(device text, start_at timestamptz, end_at timestamptz, step_seconds int)
RETURNS TABLE("time" timestamptz, rx bigint, tx bigint, rx_bytes bigint, tx_bytes bigint, coverage_pct double precision)
LANGUAGE sql STABLE AS $$
WITH bounds AS (
    SELECT greatest(step_seconds,30)*interval '1 second' AS step
), counts AS (
    SELECT date_bin(step,event_time,start_at) AS bucket,
        count(*) FILTER (WHERE direction='RX') AS rx,
        count(*) FILTER (WHERE direction='TX') AS tx,
        coalesce(sum(length) FILTER (WHERE direction='RX'),0) AS rx_bytes,
        coalesce(sum(length) FILTER (WHERE direction='TX'),0) AS tx_bytes
    FROM mesh.packet CROSS JOIN bounds WHERE device_id=device AND event_time>=start_at AND event_time<end_at
    GROUP BY 1
)
SELECT b.time,
    CASE WHEN c.rx>0 OR cov.seconds>=extract(epoch FROM b.stop-b.time)-0.01 THEN coalesce(c.rx,0) END,
    CASE WHEN c.tx>0 OR cov.seconds>=extract(epoch FROM b.stop-b.time)-0.01 THEN coalesce(c.tx,0) END,
    CASE WHEN c.rx>0 OR cov.seconds>=extract(epoch FROM b.stop-b.time)-0.01 THEN coalesce(c.rx_bytes,0) END,
    CASE WHEN c.tx>0 OR cov.seconds>=extract(epoch FROM b.stop-b.time)-0.01 THEN coalesce(c.tx_bytes,0) END,
    100*cov.seconds/nullif(extract(epoch FROM b.stop-b.time),0)
FROM bounds CROSS JOIN LATERAL (
    SELECT x AS time, least(x+step,end_at) AS stop FROM generate_series(start_at,end_at,step) x WHERE x<end_at
) b
LEFT JOIN counts c ON c.bucket=b.time
CROSS JOIN LATERAL (
    SELECT coalesce(sum(extract(epoch FROM least(s.time,b.stop)-greatest(s.covered_from,b.time))),0) AS seconds
    FROM mesh.log_snapshot s
    WHERE s.device_id=device AND s.time>b.time AND s.time<b.stop+interval '3 hours'
      AND s.covered_from<b.stop
) cov
$$;

CREATE VIEW mesh.placement_metrics AS
SELECT p.*, finish.ends_at,
    extract(epoch FROM finish.ends_at-p.started_at) AS test_seconds,
    coalesce(coverage.seconds,0) AS valid_seconds,
    100*coalesce(coverage.seconds,0)/nullif(extract(epoch FROM finish.ends_at-p.started_at),0) AS availability_pct,
    traffic.rx,traffic.tx,traffic.rx_covered,traffic.tx_covered,traffic.adverts,
    CASE WHEN coverage.seconds>0 THEN traffic.rx_covered*3600.0/coverage.seconds END AS rx_per_covered_hour,
    CASE WHEN coverage.seconds>0 THEN traffic.tx_covered*3600.0/coverage.seconds END AS tx_per_covered_hour,
    traffic.rssi_p10,traffic.rssi_median,traffic.rssi_p90,traffic.rssi_best,traffic.snr_median,traffic.snr_best,
    counters.receive_errors, heard.neighbors
FROM mesh.placement p
CROSS JOIN LATERAL (SELECT greatest(p.started_at,least(coalesce(p.ended_at,now()),now())) AS ends_at) finish
CROSS JOIN LATERAL (
    SELECT sum(extract(epoch FROM least(s.time,finish.ends_at)-greatest(p.started_at,s.covered_from))) AS seconds
    FROM mesh.log_snapshot s WHERE s.device_id=p.device_id AND s.covered_from<finish.ends_at AND s.time>p.started_at
) coverage
CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE packet.direction='RX') AS rx,
        count(*) FILTER (WHERE packet.direction='TX') AS tx,
        count(*) FILTER (WHERE packet.direction='RX' AND cov.observed) AS rx_covered,
        count(*) FILTER (WHERE packet.direction='TX' AND cov.observed) AS tx_covered,
        count(*) FILTER (WHERE packet.direction='TX' AND packet.type_id=4 AND cov.observed) AS adverts,
        percentile_cont(0.1) WITHIN GROUP (ORDER BY packet.rssi) FILTER (WHERE packet.direction='RX' AND cov.observed) AS rssi_p10,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY packet.rssi) FILTER (WHERE packet.direction='RX' AND cov.observed) AS rssi_median,
        percentile_cont(0.9) WITHIN GROUP (ORDER BY packet.rssi) FILTER (WHERE packet.direction='RX' AND cov.observed) AS rssi_p90,
        max(packet.rssi) FILTER (WHERE packet.direction='RX' AND cov.observed) AS rssi_best,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY packet.snr) FILTER (WHERE packet.direction='RX' AND cov.observed) AS snr_median,
        max(packet.snr) FILTER (WHERE packet.direction='RX' AND cov.observed) AS snr_best
    FROM mesh.packet packet
    CROSS JOIN LATERAL (
        SELECT EXISTS(SELECT 1 FROM mesh.log_snapshot s WHERE s.device_id=p.device_id
          AND packet.event_time>=s.covered_from AND packet.event_time<s.time
          AND s.time<packet.event_time+interval '3 hours') AS observed
    ) cov
    WHERE packet.device_id=p.device_id AND packet.event_time>=p.started_at AND packet.event_time<finish.ends_at
) traffic
CROSS JOIN LATERAL (
    SELECT sum((delta->>'recv_errors')::bigint) AS receive_errors FROM mesh.stat_delta s
    WHERE s.device_id=p.device_id AND s.command='stats-packets' AND s.since>=p.started_at AND s.time<=finish.ends_at
) counters
CROSS JOIN LATERAL (
    SELECT count(DISTINCT prefix) AS neighbors FROM mesh.neighbor_observation n
    WHERE n.device_id=p.device_id AND n.time>=p.started_at AND n.time<finish.ends_at
) heard;

CREATE FUNCTION mesh.retransmissions(device text, start_at timestamptz, end_at timestamptz)
RETURNS TABLE ("time" timestamptz, rx_time timestamptz, type_id smallint, src_hash text,
    dst_hash text, payload_length integer, delay_seconds double precision, confidence text)
LANGUAGE sql STABLE AS $$
SELECT tx.event_time, prior.rx_time, tx.type_id, tx.src_hash, tx.dst_hash, tx.payload_length,
    extract(epoch FROM tx.event_time-prior.rx_time)::double precision, 'Inferred'
FROM mesh.packet tx
CROSS JOIN LATERAL (
    SELECT count(*) AS candidates, min(rx.event_time) AS rx_time
    FROM mesh.packet rx
    WHERE rx.device_id=tx.device_id AND rx.direction='RX' AND rx.route='Flood'
      AND rx.type_id=tx.type_id AND rx.payload_length=tx.payload_length
      AND rx.src_hash=tx.src_hash AND rx.dst_hash=tx.dst_hash
      AND rx.event_time BETWEEN tx.event_time-interval '5 seconds' AND tx.event_time
      AND rx.sequence<tx.sequence
) prior
WHERE tx.device_id=device AND tx.direction='TX' AND tx.route='Flood'
    AND tx.event_time BETWEEN start_at AND end_at AND prior.candidates=1
ORDER BY tx.event_time DESC LIMIT 1000
$$;
