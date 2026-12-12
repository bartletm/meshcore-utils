CREATE OR REPLACE VIEW mesh.radio_dashboard AS
SELECT d.id AS device_id, c.id AS collector,
    CASE WHEN d.profile='mobile-bluetooth-companion' THEN 'Portable (Bluetooth)'
         ELSE coalesce(s.host, c.id) END AS host,
    coalesce(s.model, i.board) AS model, coalesce(s.name, i.name, d.display_name) AS name,
    coalesce(s.public_key, lower(i.public_key)) AS public_key,
    coalesce(s.firmware, i.firmware) AS firmware,
    CASE WHEN d.profile IN ('usb-companion', 'mobile-bluetooth-companion')
         THEN 'companion' ELSE 'repeater' END AS role,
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
