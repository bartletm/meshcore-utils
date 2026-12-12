CREATE TABLE mesh.companion_state (
    device_id text PRIMARY KEY REFERENCES mesh.device,
    reported_at timestamptz NOT NULL,
    host text NOT NULL,
    model text,
    firmware text,
    name text,
    public_key text CHECK (public_key ~ '^[a-f0-9]{64}$'),
    radio jsonb,
    connected boolean NOT NULL,
    last_rx timestamptz,
    last_tx_request timestamptz,
    buffer_gaps bigint NOT NULL DEFAULT 0
);

CREATE TABLE mesh.contact (
    device_id text REFERENCES mesh.device,
    public_key text CHECK (public_key ~ '^[a-f0-9]{64}$'),
    name text,
    role text NOT NULL,
    last_advert bigint,
    seen_at timestamptz NOT NULL,
    PRIMARY KEY (device_id, public_key)
);

CREATE TABLE mesh.advert_reception (
    ingest_id bigint PRIMARY KEY,
    device_id text NOT NULL REFERENCES mesh.device,
    receiver_key text NOT NULL CHECK (receiver_key ~ '^[a-f0-9]{64}$'),
    received_at timestamptz NOT NULL,
    public_key text NOT NULL CHECK (public_key ~ '^[a-f0-9]{64}$'),
    advert_time bigint NOT NULL,
    role text,
    name text,
    latitude double precision,
    longitude double precision,
    route text NOT NULL,
    relayed boolean,
    hops smallint NOT NULL,
    hash_width smallint NOT NULL,
    path text NOT NULL,
    rssi double precision,
    snr double precision,
    packet_hash text NOT NULL,
    radio jsonb NOT NULL,
    raw bytea NOT NULL
);
CREATE INDEX advert_local_key_time ON mesh.advert_reception(public_key, received_at DESC);
CREATE INDEX advert_local_received ON mesh.advert_reception(received_at DESC);
CREATE INDEX advert_local_tracker ON mesh.advert_reception(device_id, packet_hash);

CREATE TABLE mesh.map_registration (
    public_key text PRIMARY KEY CHECK (public_key ~ '^[a-f0-9]{64}$'),
    checked_at timestamptz NOT NULL,
    present boolean NOT NULL
);

CREATE TABLE mesh.external_observation (
    observer_key text CHECK (observer_key ~ '^[a-f0-9]{64}$'),
    packet_hash text,
    public_key text NOT NULL CHECK (public_key ~ '^[a-f0-9]{64}$'),
    received_at timestamptz NOT NULL,
    region text NOT NULL,
    PRIMARY KEY (observer_key, packet_hash)
);

CREATE TABLE mesh.integration_state (
    service text PRIMARY KEY CHECK (service IN ('map','letsmesh')),
    enabled boolean NOT NULL DEFAULT false,
    share_repeater_location boolean NOT NULL DEFAULT false,
    share_observer_location boolean NOT NULL DEFAULT false,
    checked_at timestamptz,
    read_error text,
    last_success timestamptz,
    failures bigint NOT NULL DEFAULT 0,
    last_error text
);
INSERT INTO mesh.integration_state(service) VALUES ('map'),('letsmesh');

CREATE TABLE mesh.integration_delivery (
    id uuid PRIMARY KEY,
    service text NOT NULL REFERENCES mesh.integration_state,
    ingest_id bigint NOT NULL,
    device_id text NOT NULL REFERENCES mesh.device,
    public_key text NOT NULL,
    advert_time bigint NOT NULL,
    dedup text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    due_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    sent_at timestamptz,
    UNIQUE (service, dedup)
);
CREATE INDEX integration_pending ON mesh.integration_delivery(service, due_at) WHERE sent_at IS NULL;
CREATE INDEX integration_sent_node ON mesh.integration_delivery(service, public_key, advert_time DESC)
    WHERE sent_at IS NOT NULL;

CREATE TABLE mesh.radio_signature (
    id uuid PRIMARY KEY,
    device_id text NOT NULL REFERENCES mesh.device,
    purpose text NOT NULL CHECK (purpose IN ('map','letsmesh')),
    data text NOT NULL,
    expires_at timestamptz NOT NULL,
    signature text CHECK (signature ~ '^[a-f0-9]{128}$')
);
CREATE INDEX radio_signature_poll ON mesh.radio_signature(device_id, expires_at) WHERE signature IS NULL;

CREATE VIEW mesh.infrastructure_registry AS
WITH candidates AS (
    SELECT public_key, role, name, received_at AS seen_at, 'verified advertisement' AS source, 1 AS rank
    FROM mesh.advert_reception WHERE role IN ('repeater','room','sensor')
    UNION ALL
    SELECT public_key, role, name, seen_at, 'companion contact', 2 FROM mesh.contact
)
SELECT DISTINCT ON (public_key) public_key, name, role, seen_at, source
FROM candidates ORDER BY public_key, rank, seen_at DESC;

CREATE VIEW mesh.local_reception_dashboard AS
SELECT device_id, receiver_key, received_at, public_key, to_timestamp(advert_time) AS advertised_at,
       role, name, route, relayed, hops, path, rssi, snr
FROM mesh.advert_reception;

CREATE VIEW mesh.radio_dashboard AS
SELECT d.id AS device_id, c.id AS collector, coalesce(s.host, c.id) AS host,
    coalesce(s.model, i.board) AS model, coalesce(s.name, i.name, d.display_name) AS name,
    coalesce(s.public_key, lower(i.public_key)) AS public_key,
    coalesce(s.firmware, i.firmware) AS firmware,
    CASE WHEN d.profile='usb-companion' THEN 'companion' ELSE 'repeater' END AS role,
    CASE WHEN d.profile='usb-companion' AND now()-s.reported_at<interval '2 minutes' THEN s.connected
         WHEN d.profile<>'usb-companion' AND now()-h.time<interval '2 minutes'
         THEN (h.health->>'serial_connected')::boolean END AS serial_connected,
    c.last_contact, coalesce(s.last_rx, rx.event_time) AS last_rx, tx.event_time AS last_tx,
    s.last_tx_request, s.buffer_gaps
FROM mesh.device d LEFT JOIN mesh.collector c ON c.device_id=d.id
LEFT JOIN mesh.companion_state s ON s.device_id=d.id
LEFT JOIN LATERAL (
    SELECT max(value) FILTER (WHERE command='board') AS board,
           max(value) FILTER (WHERE command='ver') AS firmware,
           max(value) FILTER (WHERE command='get name') AS name,
           max(value) FILTER (WHERE command='get public.key') AS public_key
    FROM mesh.inventory WHERE device_id=d.id
) i ON true
LEFT JOIN LATERAL (
    SELECT time, value AS health FROM mesh.collector_health WHERE collector_id=c.id ORDER BY time DESC LIMIT 1
) h ON true
LEFT JOIN LATERAL (
    SELECT event_time FROM mesh.packet WHERE device_id=d.id AND direction='RX' ORDER BY event_time DESC LIMIT 1
) rx ON s.device_id IS NULL
LEFT JOIN LATERAL (
    SELECT event_time FROM mesh.packet WHERE device_id=d.id AND direction='TX' ORDER BY event_time DESC LIMIT 1
) tx ON s.device_id IS NULL;

CREATE VIEW mesh.integration_dashboard AS
SELECT i.service, i.enabled, i.last_success, i.failures, i.last_error,
       i.checked_at AS last_public_check, i.read_error,
       i.share_repeater_location, i.share_observer_location,
       (SELECT count(*) FROM mesh.integration_delivery q WHERE q.service=i.service
         AND q.sent_at IS NULL AND q.expires_at>now()) AS pending,
       (SELECT count(DISTINCT public_key) FROM mesh.integration_delivery q
         WHERE q.service=i.service AND q.sent_at IS NOT NULL) AS nodes_submitted_30d,
       (SELECT count(DISTINCT a.public_key) FROM mesh.advert_reception a
         LEFT JOIN mesh.radio_dashboard d ON d.public_key=a.public_key
         WHERE a.role IN ('repeater','room','sensor')
         AND a.received_at > now()-CASE WHEN i.service='map' THEN interval '7 days' ELSE interval '1 day' END
         AND (a.latitude IS NULL OR
              CASE d.role WHEN 'repeater' THEN i.share_repeater_location
                          WHEN 'companion' THEN i.share_observer_location ELSE true END)) AS eligible_infrastructure
FROM mesh.integration_state i;
