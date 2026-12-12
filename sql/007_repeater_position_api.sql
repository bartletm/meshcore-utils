ALTER TABLE mesh.collector ADD COLUMN repeater_position_at timestamptz;
ALTER TABLE mesh.diagnostic ADD COLUMN request jsonb;
