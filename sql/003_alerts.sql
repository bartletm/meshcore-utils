CREATE TABLE mesh.alert_setting (
    device_id text PRIMARY KEY REFERENCES mesh.device,
    battery_low_v double precision NOT NULL DEFAULT 3.5 CHECK (battery_low_v BETWEEN 0 AND 8),
    decline_v_per_hour double precision NOT NULL DEFAULT 0.07 CHECK (decline_v_per_hour>0),
    queue_depth integer NOT NULL DEFAULT 8 CHECK (queue_depth>0),
    tx_limit_pct double precision NOT NULL DEFAULT 10 CHECK (tx_limit_pct BETWEEN 1 AND 100),
    clock_skew_seconds integer NOT NULL DEFAULT 180 CHECK (clock_skew_seconds>=60),
    rx_error_pct double precision NOT NULL DEFAULT 30 CHECK (rx_error_pct BETWEEN 1 AND 100),
    rx_min_samples integer NOT NULL DEFAULT 25 CHECK (rx_min_samples>0)
);

CREATE VIEW mesh.processing_health AS
SELECT count(*) AS pending,coalesce(extract(epoch FROM now()-min(accepted_at)),0)::double precision AS oldest_seconds
FROM mesh.raw_response WHERE processed_at IS NULL;

CREATE VIEW mesh.alert_status AS
SELECT s.device_id, s.last_contact, s.last_core, s.health_at, s.health,
    s.battery_v::double precision AS battery_v,s.queue_len::int AS queue_len,s.last_skew_seconds,
    coalesce(th.battery_low_v,3.5) AS battery_low_v,
    coalesce(th.decline_v_per_hour,0.07) AS decline_v_per_hour,
    coalesce(th.queue_depth,8) AS queue_depth,
    coalesce(th.tx_limit_pct,10) AS tx_limit_pct,
    coalesce(th.clock_skew_seconds,180) AS clock_skew_seconds,
    coalesce(th.rx_error_pct,30) AS rx_error_pct,
    coalesce(th.rx_min_samples,25) AS rx_min_samples
FROM mesh.status s LEFT JOIN mesh.alert_setting th USING(device_id);
