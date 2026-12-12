-- Run as the MeshCore schema owner in a database with the TimescaleDB extension.
SELECT create_hypertable('mesh.packet', 'event_time', chunk_time_interval => interval '7 days', if_not_exists => true, migrate_data => true);
SELECT create_hypertable('mesh.stat', 'time', chunk_time_interval => interval '7 days', if_not_exists => true, migrate_data => true);
SELECT create_hypertable('mesh.collector_health', 'time', chunk_time_interval => interval '7 days', if_not_exists => true, migrate_data => true);
