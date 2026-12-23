-- One shared schedule across interchangeable USB receivers. A grant is consumed
-- in the transaction returning /work, even when the HTTPS response is lost.
CREATE TABLE mesh.discovery_schedule (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    collectors text[] NOT NULL DEFAULT '{}',
    enabled boolean NOT NULL DEFAULT false,
    diagnostic_minutes int CHECK(diagnostic_minutes IN (10,15)),
    diagnostic_until timestamptz, manual_until timestamptz,
    last_grant timestamptz, next_due timestamptz
);
INSERT INTO mesh.discovery_schedule DEFAULT VALUES;

CREATE TABLE mesh.discovery (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    device_id text REFERENCES mesh.device, collector_id text REFERENCES mesh.collector,
    scheduled_at timestamptz NOT NULL DEFAULT now(), mode text NOT NULL,
    requested_at timestamptz, completed_at timestamptz, window_seconds integer DEFAULT 60,
    status text NOT NULL, reason text, cli_reply text,
    placement_id uuid, experiment text, antenna text, radio jsonb,
    noise_dbm double precision, tx_seconds integer, duty_pct float8, request_ms float8,
    baseline_at timestamptz, scans integer, max_gap_seconds float8,
    log_covered boolean, tx_observed boolean, eligible boolean NOT NULL DEFAULT false,
    packets jsonb, confirmed_count integer
);
CREATE INDEX discovery_device_time ON mesh.discovery(device_id,scheduled_at);
CREATE VIEW mesh.discovery_history AS
SELECT d.*,coalesce(requested_at,scheduled_at) AS time,
    CASE WHEN status IN ('granted','monitoring') AND scheduled_at < now()-interval '2 minutes'
         THEN 'missing telemetry' ELSE status END AS outcome
FROM mesh.discovery d;

-- Retain known full keys beyond raw advert retention, including collisions.
CREATE TABLE mesh.neighbor_key (
    public_key text PRIMARY KEY, name text, seen_at timestamptz NOT NULL
);
CREATE FUNCTION mesh.keep_neighbor_key() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO mesh.neighbor_key VALUES (lower(NEW.public_key),NEW.name,NEW.received_at)
    ON CONFLICT(public_key) DO UPDATE SET name=excluded.name,seen_at=excluded.seen_at
    WHERE excluded.seen_at>=mesh.neighbor_key.seen_at;
    RETURN NEW;
END $$;
CREATE TRIGGER keep_neighbor_key AFTER INSERT ON mesh.advert_reception
FOR EACH ROW WHEN (NEW.role IN ('repeater','room','sensor')) EXECUTE FUNCTION mesh.keep_neighbor_key();
INSERT INTO mesh.neighbor_key SELECT lower(public_key),name,seen_at FROM mesh.infrastructure_registry
WHERE source='verified advertisement' ON CONFLICT DO NOTHING;

CREATE VIEW mesh.neighbor_identity AS
WITH keys AS (
    SELECT upper(left(public_key,8)) AS prefix,count(*) AS matches,min(public_key) AS key,min(name) AS name
    FROM mesh.neighbor_key GROUP BY 1
)
SELECT n.*,coalesce(k.matches,0)>1 AS ambiguous,
    CASE WHEN k.matches=1 THEN k.key END AS public_key,
    CASE WHEN k.matches>1 THEN NULL ELSE coalesce(n.verified_name,k.name) END AS name
FROM mesh.neighbor_current n LEFT JOIN keys k USING(prefix);

-- A failed read has a null count. Retain the original success-only scan table
-- for existing consumers and include older scans whose command sample expired.
CREATE VIEW mesh.neighbor_scans AS
SELECT coalesce(s.device_id,c.device_id) AS device_id,coalesce(s.time,c.time) AS time,
       coalesce(s.ingest_id,c.ingest_id) AS ingest_id,s.count,s.count IS NOT NULL AS success,
       coalesce(c.parse_error,c.status,'complete') AS status
FROM mesh.neighbor_scan s FULL JOIN
    (SELECT * FROM mesh.command_sample WHERE command='neighbors') c
    USING(device_id,time,ingest_id);

CREATE TABLE mesh.neighbor_reception (
    device_id text REFERENCES mesh.device, prefix text, time timestamptz NOT NULL,
    observed_at timestamptz NOT NULL, ingest_id bigint, snr float8 NOT NULL,
    origin text NOT NULL DEFAULT 'unknown', discovery_id uuid REFERENCES mesh.discovery,
    rssi float8, outbound_snr float8, latency_ms float8,
    PRIMARY KEY(device_id,prefix,ingest_id)
);
CREATE INDEX neighbor_heard ON mesh.neighbor_reception(device_id,time);
CREATE INDEX neighbor_cycle ON mesh.neighbor_reception(discovery_id) WHERE discovery_id IS NOT NULL;

LOCK TABLE mesh.neighbor_observation IN SHARE ROW EXCLUSIVE MODE;
-- Firmware age is integral RTC seconds. Ignore jitter and old entries whose
-- reconstructed reception predates the preceding observation (clock steps).
CREATE FUNCTION mesh.new_hearing(heard timestamptz, previous_heard timestamptz,
                                previous_scan timestamptz) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT previous_heard IS NULL OR
           (heard>previous_heard+interval '3 seconds' AND heard>=previous_scan-interval '2 seconds')
$$;
INSERT INTO mesh.neighbor_reception(device_id,prefix,time,observed_at,ingest_id,snr)
SELECT device_id,prefix,last_heard,time,ingest_id,snr FROM (
    SELECT o.*,lag(last_heard) OVER w AS prev_heard,lag(time) OVER w AS prev_scan
    FROM mesh.neighbor_observation o WINDOW w AS (PARTITION BY device_id,prefix ORDER BY time,ingest_id)
) history WHERE mesh.new_hearing(last_heard,prev_heard,prev_scan);

CREATE FUNCTION mesh.keep_hearing() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    prior mesh.neighbor_observation%ROWTYPE;
BEGIN
    SELECT * INTO prior FROM mesh.neighbor_observation
    WHERE device_id=NEW.device_id AND prefix=NEW.prefix
    ORDER BY time DESC,ingest_id DESC LIMIT 1;
    IF mesh.new_hearing(NEW.last_heard,prior.last_heard,prior.time) THEN
        INSERT INTO mesh.neighbor_reception(device_id,prefix,time,observed_at,ingest_id,snr)
        VALUES (NEW.device_id,NEW.prefix,NEW.last_heard,NEW.time,NEW.ingest_id,NEW.snr);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER keep_hearing BEFORE INSERT ON mesh.neighbor_observation
FOR EACH ROW EXECUTE FUNCTION mesh.keep_hearing();

CREATE VIEW mesh.neighbor_history AS
SELECT r.*,p.id AS placement_id,p.label AS experiment,p.antenna,
       CASE WHEN discovery_id IS NULL THEN 'Passive' ELSE 'Active' END AS collection
FROM mesh.neighbor_reception r LEFT JOIN LATERAL (
    SELECT id,label,antenna FROM mesh.placement WHERE device_id=r.device_id
      AND started_at<=r.time AND (ended_at IS NULL OR ended_at>r.time)
    ORDER BY started_at DESC LIMIT 1
) p ON true;

-- Freeze the per-cycle cohort at the pre-scan, including newly heard peers
-- in the results but excluding their first probe from reliability denominators.
CREATE VIEW mesh.neighbor_attempt AS
SELECT d.device_id,n.prefix,d.id,d.time,d.placement_id,d.experiment,d.outcome,
       d.eligible AND n.first_seen<=d.baseline_at AS eligible,
       CASE WHEN d.confirmed_count IS NOT NULL THEN coalesce(r.confirmed,false) END AS confirmed,
       coalesce(r.probable,false) AS probable,
       CASE WHEN r.confirmed THEN 'confirmed active'
            WHEN r.probable THEN 'probable active'
            WHEN r.observed THEN 'unknown'
            WHEN NOT d.eligible THEN 'missing telemetry'
            ELSE 'no observed response' END AS observation
FROM mesh.discovery_history d JOIN mesh.neighbor n ON n.device_id=d.device_id
  AND n.first_seen<=coalesce(d.completed_at,d.requested_at)
LEFT JOIN LATERAL (
    SELECT bool_or(origin='confirmed active') AS confirmed,bool_or(origin='probable active') AS probable,
           count(*)>0 AS observed
    FROM mesh.neighbor_reception r WHERE r.discovery_id=d.id AND r.prefix=n.prefix
) r ON true
WHERE d.requested_at IS NOT NULL;

CREATE VIEW mesh.discovery_health AS
SELECT enabled,collectors,last_grant,next_due,manual_until,
       CASE WHEN diagnostic_until>now() THEN diagnostic_minutes ELSE 30 END AS interval_minutes,
       diagnostic_until,(SELECT max(requested_at) FROM mesh.discovery) AS last_request,
       (SELECT max(requested_at) FROM mesh.discovery WHERE eligible) AS last_success
FROM mesh.discovery_schedule;

-- Packet log provides packet shape only. Expose a conservative exclusion for
-- comparisons without modifying all-traffic counters or the original log.
CREATE VIEW mesh.discovery_packet AS
SELECT device_id,event_time,collected_at,sequence,direction,length,payload_length,snr,rssi,
       CASE length WHEN 12 THEN 'request shape' WHEN 40 THEN 'response shape' END AS shape
FROM mesh.packet WHERE type_id=11 AND route='Direct'
AND (length,payload_length) IN ((12,10),(40,38));

CREATE FUNCTION mesh.neighbor_visibility(receiver text, begin_at timestamptz, stop_at timestamptz,
                                         step_seconds int, mode text DEFAULT 'All')
RETURNS TABLE("time" timestamptz,device_id text,prefix text,state text,scans bigint,receptions bigint)
LANGUAGE sql STABLE AS $$
WITH bounds AS (
    SELECT greatest(60,step_seconds)*interval '1 second' AS step
), grid AS (
    SELECT t AS bucket,n.prefix FROM bounds
    CROSS JOIN generate_series(begin_at,stop_at,step) t
    JOIN mesh.neighbor_current n ON n.device_id=receiver
    WHERE t<stop_at AND n.first_seen<least(t+step,stop_at)
), coverage AS (
    SELECT date_bin(step,time,begin_at) AS bucket,count(*) FILTER(WHERE success) AS scans
    FROM mesh.neighbor_scans,bounds WHERE device_id=receiver AND time>=begin_at AND time<stop_at
    GROUP BY 1
), heard AS (
    SELECT date_bin(step,time,begin_at) AS bucket,prefix,count(*) AS receptions,
        bool_or(origin='confirmed active') AS confirmed,bool_or(origin='probable active') AS probable,
        bool_or(origin='confirmed passive') AS passive,bool_or(collection='Passive') AS outside_probe
    FROM mesh.neighbor_history,bounds WHERE device_id=receiver AND time>=begin_at AND time<stop_at
      AND (mode='All' OR collection=mode) GROUP BY 1,2
), probes AS (
    SELECT date_bin(step,time,begin_at) AS bucket,prefix,bool_or(eligible) AS attempted,
        bool_or(observation='no observed response') AS missed
    FROM mesh.neighbor_attempt,bounds WHERE device_id=receiver AND time>=begin_at AND time<stop_at
      AND mode<>'Passive' GROUP BY 1,2
)
SELECT g.bucket,receiver,g.prefix,
    CASE WHEN h.confirmed THEN 'confirmed active' WHEN h.probable THEN 'probable active'
         WHEN h.passive THEN 'confirmed passive' WHEN h.outside_probe THEN 'passive scan'
         WHEN h.receptions>0 THEN 'unknown'
         WHEN p.missed THEN 'no observed response'
         WHEN c.scans IS NULL OR c.scans=0 OR p.attempted=false THEN 'missing telemetry'
         ELSE 'no recent observation' END,
    coalesce(c.scans,0),coalesce(h.receptions,0)
FROM grid g LEFT JOIN coverage c USING(bucket) LEFT JOIN heard h USING(bucket,prefix)
LEFT JOIN probes p USING(bucket,prefix)
$$;

CREATE FUNCTION mesh.neighbor_summary(receiver text,begin_at timestamptz,stop_at timestamptz,
                                      mode text DEFAULT 'All',placements text[] DEFAULT NULL)
RETURNS TABLE(device_id text,prefix text,name text,public_key text,ambiguous boolean,
              first_seen timestamptz,last_heard timestamptz,latest_snr float8,median_snr float8,
              best_snr float8,worst_snr float8,receptions bigint,confirmed bigint,eligible bigint,
              confirmed_pct numeric,probable bigint,probable_pct numeric,longest_gap_seconds numeric,
              visibility text)
LANGUAGE sql STABLE AS $$
WITH heard AS (
    SELECT prefix,time,snr,time-lag(time) OVER (PARTITION BY prefix ORDER BY time) AS gap
    FROM mesh.neighbor_history WHERE device_id=receiver AND time>=begin_at AND time<stop_at
      AND (mode='All' OR mode=collection)
      AND (placements IS NULL OR coalesce(placement_id::text,'none')=ANY(placements))
), stats AS (
    SELECT prefix,max(time) AS last_heard,(array_agg(snr ORDER BY time DESC))[1] AS latest,
        percentile_cont(0.5) WITHIN GROUP(ORDER BY snr) AS median,max(snr) AS best,min(snr) AS worst,
        count(*) AS receptions,extract(epoch FROM max(gap)) AS longest FROM heard GROUP BY prefix
), probes AS (
    SELECT prefix,count(*) AS attempts,
        CASE WHEN count(confirmed)=count(*) THEN count(*) FILTER(WHERE confirmed) END AS confirmed,
        count(*) FILTER(WHERE probable) AS probable
    FROM mesh.neighbor_attempt WHERE device_id=receiver AND time>=begin_at AND time<stop_at AND eligible
      AND mode<>'Passive' AND (placements IS NULL OR coalesce(placement_id::text,'none')=ANY(placements))
    GROUP BY prefix
), latest AS (
    SELECT time,success FROM mesh.neighbor_scans WHERE device_id=receiver AND time<stop_at
    ORDER BY time DESC,ingest_id DESC LIMIT 1
)
SELECT n.device_id,n.prefix,n.name,n.public_key,n.ambiguous,n.first_seen,s.last_heard,s.latest,s.median,
    s.best,s.worst,coalesce(s.receptions,0),p.confirmed,coalesce(p.attempts,0),
    round(100.0*p.confirmed/nullif(p.attempts,0),1),p.probable,round(100.0*p.probable/nullif(p.attempts,0),1),
    s.longest,CASE WHEN l.time IS NULL OR NOT l.success OR stop_at-l.time>interval '150 seconds'
        THEN 'missing telemetry'
        WHEN EXISTS(SELECT 1 FROM mesh.neighbor_observation o WHERE o.device_id=receiver
                    AND o.prefix=n.prefix AND o.time=l.time) THEN 'listed' ELSE 'unlisted' END
FROM mesh.neighbor_identity n LEFT JOIN stats s USING(prefix) LEFT JOIN probes p USING(prefix)
LEFT JOIN latest l ON true WHERE n.device_id=receiver AND n.first_seen<stop_at
$$;
