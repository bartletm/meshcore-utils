CREATE VIEW mesh.consumer_contacts AS
SELECT DISTINCT ON (public_key)
    public_key, coalesce(nullif(name,''),left(public_key,8)) AS name,
    role, latitude, longitude, received_at
FROM mesh.advert_reception
WHERE latitude IS NOT NULL AND longitude IS NOT NULL
  AND (latitude<>0 OR longitude<>0)
ORDER BY public_key,advert_time DESC,received_at DESC,ingest_id DESC;

CREATE VIEW mesh.consumer_relay_hops AS
WITH identities AS (
    SELECT public_key FROM mesh.advert_reception
    UNION
    SELECT public_key FROM mesh.contact
    UNION
    SELECT public_key FROM mesh.radio_dashboard WHERE public_key IS NOT NULL
), prefixes AS (
    SELECT width,left(public_key,2*width) AS prefix,min(public_key) AS public_key
    FROM identities CROSS JOIN generate_series(1,3) width
    GROUP BY width,left(public_key,2*width)
    HAVING count(*)=1
)
SELECT a.ingest_id,a.received_at,a.name AS origin_name,a.hops,p.hop,
    CASE WHEN p.hop=0 THEN a.public_key ELSE owner.public_key END AS public_key,
    CASE WHEN p.hop=0 THEN coalesce(nullif(a.name,''),left(a.public_key,8))
         ELSE coalesce(loc.name,known.name,'#'||upper(p.prefix)) END AS label
FROM mesh.advert_reception a
CROSS JOIN LATERAL (
    SELECT step AS hop,substr(a.path, (step-1)*2*a.hash_width+1, 2*a.hash_width) AS prefix
    FROM generate_series(0,a.hops) step
) p
LEFT JOIN prefixes owner ON p.hop>0 AND owner.width=a.hash_width AND owner.prefix=p.prefix
LEFT JOIN mesh.consumer_contacts loc ON loc.public_key=owner.public_key
LEFT JOIN mesh.infrastructure_registry known ON known.public_key=owner.public_key
WHERE a.route IN ('flood','transport_flood') AND a.hops>0 AND a.hash_width BETWEEN 1 AND 3
  AND length(a.path)=2*a.hash_width*a.hops;
