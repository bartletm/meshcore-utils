CREATE SCHEMA IF NOT EXISTS mesh;

CREATE TABLE mesh.device (
    id text PRIMARY KEY,
    display_name text NOT NULL,
    profile text NOT NULL DEFAULT 'repeater-a292187',
    last_core timestamptz,
    uptime bigint,
    boot_estimate timestamptz,
    epoch bigint NOT NULL DEFAULT 0,
    error_mask integer,
    last_skew_seconds double precision
);
CREATE TABLE mesh.collector (
    id text PRIMARY KEY,
    device_id text NOT NULL UNIQUE REFERENCES mesh.device,
    token_sha256 bytea NOT NULL,
    settings jsonb NOT NULL DEFAULT '{}',
    last_contact timestamptz,
    enabled boolean NOT NULL DEFAULT true
);
CREATE TABLE mesh.receipt (
    collector_id text REFERENCES mesh.collector,
    delivery_id uuid,
    digest bytea NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (collector_id, delivery_id)
);
CREATE INDEX receipt_age ON mesh.receipt (accepted_at);

CREATE TABLE mesh.raw_response (
    ingest_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    collector_id text NOT NULL,
    delivery_id uuid NOT NULL,
    device_id text NOT NULL REFERENCES mesh.device,
    command text NOT NULL,
    started_at timestamptz NOT NULL,
    collected_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    duration_ms integer NOT NULL,
    status text NOT NULL,
    raw_gzip bytea NOT NULL,
    raw_bytes integer NOT NULL,
    processed_at timestamptz,
    parse_error text,
    FOREIGN KEY (collector_id, delivery_id) REFERENCES mesh.receipt
);
CREATE INDEX raw_unprocessed ON mesh.raw_response (ingest_id) WHERE processed_at IS NULL;

CREATE TABLE mesh.command_sample (
    ingest_id bigint PRIMARY KEY,
    device_id text NOT NULL REFERENCES mesh.device,
    collector_id text NOT NULL REFERENCES mesh.collector,
    command text NOT NULL,
    time timestamptz NOT NULL,
    duration_ms integer NOT NULL,
    status text NOT NULL,
    parse_error text,
    raw_bytes integer NOT NULL
);
CREATE INDEX command_device_time ON mesh.command_sample (device_id, command, time DESC);

CREATE TABLE mesh.log_state (
    device_id text PRIMARY KEY REFERENCES mesh.device,
    hashes bytea NOT NULL,
    next_sequence bigint NOT NULL,
    last_complete timestamptz NOT NULL,
    high_event_time timestamptz,
    prior_status text NOT NULL
);

CREATE TABLE mesh.log_snapshot (
    ingest_id bigint PRIMARY KEY,
    device_id text NOT NULL REFERENCES mesh.device,
    time timestamptz NOT NULL,
    covered_from timestamptz,
    transition text NOT NULL,
    line_count integer NOT NULL,
    new_count integer NOT NULL,
    parse_errors integer NOT NULL,
    bytes integer NOT NULL
);
CREATE INDEX log_snapshot_device_time ON mesh.log_snapshot (device_id, time DESC);

CREATE TABLE mesh.packet (
    device_id text NOT NULL REFERENCES mesh.device,
    sequence bigint NOT NULL,
    event_time timestamptz NOT NULL,
    collected_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    ingest_id bigint NOT NULL,
    direction text NOT NULL,
    length integer NOT NULL,
    payload_length integer NOT NULL,
    type_id smallint NOT NULL,
    packet_type text NOT NULL,
    route text NOT NULL,
    rssi double precision,
    snr double precision,
    score integer,
    src_hash text,
    dst_hash text,
    raw_line text NOT NULL,
    parser text NOT NULL,
    PRIMARY KEY (device_id, event_time, sequence)
);
CREATE INDEX packet_collection_time ON mesh.packet (collected_at);
CREATE INDEX packet_correlation ON mesh.packet (device_id, type_id, payload_length, route, src_hash, dst_hash, event_time);

CREATE TABLE mesh.stat (
    device_id text NOT NULL REFERENCES mesh.device,
    command text NOT NULL,
    time timestamptz NOT NULL,
    ingest_id bigint NOT NULL,
    epoch bigint NOT NULL,
    value jsonb NOT NULL,
    delta jsonb NOT NULL DEFAULT '{}',
    since timestamptz,
    PRIMARY KEY (device_id, command, time, ingest_id)
);
CREATE TABLE mesh.counter_head (
    device_id text REFERENCES mesh.device,
    command text,
    time timestamptz NOT NULL,
    epoch bigint NOT NULL,
    value jsonb NOT NULL,
    PRIMARY KEY (device_id, command)
);
CREATE TABLE mesh.inventory (
    device_id text REFERENCES mesh.device, command text,
    time timestamptz NOT NULL, value text NOT NULL,
    PRIMARY KEY (device_id, command)
);
CREATE TABLE mesh.collector_health (
    collector_id text REFERENCES mesh.collector,
    time timestamptz NOT NULL,
    ingest_id bigint NOT NULL,
    value jsonb NOT NULL,
    PRIMARY KEY (collector_id, time, ingest_id)
);
CREATE TABLE mesh.neighbor_scan (
    device_id text REFERENCES mesh.device, time timestamptz,
    ingest_id bigint, count integer NOT NULL,
    PRIMARY KEY (device_id, time, ingest_id)
);
CREATE TABLE mesh.neighbor_observation (
    device_id text REFERENCES mesh.device, prefix text, time timestamptz,
    ingest_id bigint, last_heard timestamptz NOT NULL,
    age_seconds bigint NOT NULL, snr double precision NOT NULL,
    PRIMARY KEY (device_id, prefix, time, ingest_id)
);
CREATE INDEX neighbor_observation_time ON mesh.neighbor_observation (device_id, time DESC);
CREATE TABLE mesh.neighbor (
    device_id text REFERENCES mesh.device, prefix text,
    first_seen timestamptz NOT NULL, last_seen timestamptz NOT NULL,
    last_heard timestamptz NOT NULL, snr double precision NOT NULL, best_snr double precision NOT NULL,
    PRIMARY KEY (device_id, prefix)
);

CREATE TABLE mesh.event (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id text REFERENCES mesh.device,
    time timestamptz NOT NULL, kind text NOT NULL, detail jsonb NOT NULL DEFAULT '{}'
);
CREATE INDEX event_device_time ON mesh.event (device_id, time DESC);
CREATE TABLE mesh.diagnostic (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    collector_id text NOT NULL REFERENCES mesh.collector,
    command text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    completed_at timestamptz,
    status text,
    raw_gzip bytea
);
CREATE INDEX diagnostic_queue ON mesh.diagnostic (collector_id, created_at) WHERE completed_at IS NULL;

CREATE TABLE mesh.placement (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    device_id text NOT NULL REFERENCES mesh.device,
    label text NOT NULL,
    antenna text NOT NULL,
    height_m numeric CHECK (height_m >= 0),
    started_at timestamptz NOT NULL,
    ended_at timestamptz CHECK (ended_at > started_at),
    notes text
);
CREATE UNIQUE INDEX one_active_placement ON mesh.placement (device_id) WHERE ended_at IS NULL;
