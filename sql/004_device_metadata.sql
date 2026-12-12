ALTER TABLE mesh.alert_setting ADD COLUMN log_warning_bytes integer NOT NULL DEFAULT 12288
    CHECK (log_warning_bytes BETWEEN 2048 AND 2097152);

CREATE OR REPLACE VIEW mesh.alert_status AS
SELECT s.device_id, s.last_contact, s.last_core, s.health_at, s.health,
    s.battery_v::double precision AS battery_v,s.queue_len::int AS queue_len,s.last_skew_seconds,
    coalesce(th.battery_low_v,3.5) AS battery_low_v,
    coalesce(th.decline_v_per_hour,0.07) AS decline_v_per_hour,
    coalesce(th.queue_depth,8) AS queue_depth,
    coalesce(th.tx_limit_pct,10) AS tx_limit_pct,
    coalesce(th.clock_skew_seconds,180) AS clock_skew_seconds,
    coalesce(th.rx_error_pct,30) AS rx_error_pct,
    coalesce(th.rx_min_samples,25) AS rx_min_samples,
    s.last_full_log,s.log_bytes,coalesce(th.log_warning_bytes,12288) AS log_warning_bytes
FROM mesh.status s LEFT JOIN mesh.alert_setting th USING(device_id);

CREATE TABLE mesh.verified_neighbor_label (
    device_id text NOT NULL REFERENCES mesh.device,
    prefix text NOT NULL CHECK(prefix ~ '^[0-9A-F]{8}$'),
    name text NOT NULL,
    evidence text NOT NULL,
    set_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id,prefix)
);
CREATE OR REPLACE VIEW mesh.neighbor_current AS
SELECT n.*, recent.time AS table_observed_at, n.last_seen=recent.time AS in_current_table,
    label.name AS verified_name, label.evidence AS label_evidence
FROM mesh.neighbor n
LEFT JOIN LATERAL (
    SELECT time FROM mesh.neighbor_scan s WHERE s.device_id=n.device_id
    ORDER BY time DESC, ingest_id DESC LIMIT 1
) recent ON true
LEFT JOIN mesh.verified_neighbor_label label USING (device_id,prefix);
