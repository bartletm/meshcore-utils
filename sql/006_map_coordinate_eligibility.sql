CREATE OR REPLACE VIEW mesh.integration_dashboard AS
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
         AND (i.service<>'map' OR a.latitude IS NOT NULL)
         AND a.received_at > now()-CASE WHEN i.service='map' THEN interval '7 days' ELSE interval '1 day' END
         AND (a.latitude IS NULL OR
              CASE d.role WHEN 'repeater' THEN i.share_repeater_location
                          WHEN 'companion' THEN i.share_observer_location ELSE true END)) AS eligible_infrastructure
FROM mesh.integration_state i;
