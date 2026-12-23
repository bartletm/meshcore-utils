"""Publish selected decoded history to a local, read-only MCP snapshot.

The source connection is read-only. The wider collector database role is
needed for retained inventory responses and advertisement hashes, so only
this offline export process uses it. No raw payload or position is exported.
"""
import argparse
import gzip
import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from .firmware import response


INVENTORY_COMMANDS = (
    "board", "ver", "get name", "get radio", "get tx",
    "get advert.interval", "get flood.advert.interval", "get dutycycle",
)
SCHEMA = """
CREATE TABLE snapshot (exported_at TEXT NOT NULL, skipped_inventory INTEGER NOT NULL);
CREATE TABLE inventory (
    ingest_id INTEGER PRIMARY KEY, device_id TEXT NOT NULL, time TEXT NOT NULL,
    command TEXT NOT NULL, value TEXT NOT NULL
);
CREATE INDEX inventory_device_time ON inventory(device_id,time,ingest_id);
CREATE TABLE advertisement (
    ingest_id INTEGER PRIMARY KEY, receiver_id TEXT NOT NULL, received_at TEXT NOT NULL,
    origin_public_key TEXT NOT NULL, advertised_at INTEGER NOT NULL,
    role TEXT NOT NULL, name TEXT, route TEXT NOT NULL, relayed INTEGER,
    hops INTEGER NOT NULL, hash_width INTEGER NOT NULL, path TEXT NOT NULL,
    rssi REAL, snr REAL, packet_hash TEXT NOT NULL
);
CREATE INDEX advertisement_time ON advertisement(received_at,ingest_id);
"""


def iso(value):
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def export_history(database_file, destination):
    destination = Path(destination)
    os.umask(0o077)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=".history-", delete=False) as file:
        temporary = Path(file.name)
    try:
        with psycopg.connect(
            Path(database_file).read_text().strip(),
            connect_timeout=5,
            options="-c timezone=UTC -c statement_timeout=30000 -c default_transaction_read_only=on",
        ) as source, sqlite3.connect(temporary) as target:
            target.executescript(SCHEMA)
            skipped = 0
            for ingest_id, device, time, command, compressed in source.execute("""
                SELECT ingest_id,device_id,collected_at,command,raw_gzip
                FROM mesh.raw_response r
                WHERE command=ANY(%s) AND status='complete' AND processed_at IS NOT NULL
                  AND parse_error IS NULL AND EXISTS (
                      SELECT 1 FROM mesh.device d WHERE d.id=r.device_id
                      AND d.profile='repeater-a292187')
                ORDER BY collected_at,ingest_id
            """, (list(INVENTORY_COMMANDS),)):
                try:
                    value = response(gzip.decompress(compressed), command)[0].removeprefix("> ").strip()
                    if not value or "\x00" in value:
                        raise ValueError("invalid value")
                except (ValueError, IndexError, OSError):
                    skipped += 1
                    continue
                target.execute("INSERT INTO inventory VALUES (?,?,?,?,?)",
                               (ingest_id, device, iso(time), command, value))
            for row in source.execute("""
                SELECT ingest_id,device_id,received_at,public_key,advert_time,role,name,
                       route,relayed,hops,hash_width,path,rssi,snr,packet_hash
                FROM mesh.advert_reception WHERE role IN ('repeater','room','sensor')
                ORDER BY received_at,ingest_id
            """):
                target.execute("INSERT INTO advertisement VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                               (*row[:2], iso(row[2]), *row[3:]))
            target.execute("INSERT INTO snapshot VALUES (?,?)", (iso(datetime.now(timezone.utc)), skipped))
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-file", required=True)
    parser.add_argument("--destination", required=True)
    args = parser.parse_args()
    export_history(args.database_file, args.destination)


if __name__ == "__main__":
    main()
