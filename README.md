# MeshCore Utils

MeshCore Utils collects and analyses telemetry from stock MeshCore repeaters and compatible USB Companions. It provides packet history, radio and collector health, placement comparisons, remote diagnostics, Grafana dashboards and alerts, and optional MeshCore Map and LetsMesh integrations.

- [Architecture and compatibility](#architecture-and-compatibility)
- [What we collect](#what-we-collect)
- [Install from scratch](#install-from-scratch)
- [Daily operation](#daily-operation)
- [Companion bridge and public integrations](#companion-bridge-and-public-integrations)
- [Troubleshooting and recovery](#troubleshooting-and-recovery)
- [Development and maintenance](#development-and-maintenance)

## Architecture and compatibility

```mermaid
flowchart LR
    R[Stock MeshCore repeater] <-->|USB serial| P[Pi collector and SQLite queue]
    P -->|Outbound HTTPS| C[Central ingestion and processing]
    H[USB Companion owner] -->|Loopback API| B[Optional bridge]
    B -->|Outbound HTTPS| C
    C -->|Durable raw responses and derived data| D[(PostgreSQL and TimescaleDB)]
    G[Grafana dashboards and alerts] -->|Read-only SQL| D
    C -.->|Optional publication| M[MeshCore Map and LetsMesh]
```

The Pi schedules commands, captures raw responses, and attaches a collector identity, UTC timestamps, outcomes, and stable delivery IDs. It buffers on local disk and polls for approved jobs. The central server handles decoding, deduplication, counters, history, analytics, retention, and integration jobs. Adding another radio means registering another device and collector with its own token and serial path. The current registration schema pairs each device with one collector ID.

With its own power, the repeater continues to operate as a radio when the Pi, server, or LAN is down. The Pi needs only Python, pyserial, and SQLite. The known repeater profile is `repeater-a292187`, verified on stock SenseCAP P1-Pro MeshCore `v1.19.0-a292187` firmware. The CLI decoder is versioned in [firmware.py](meshtelemetry/firmware.py). Other repeater profiles can retain collectable raw replies. Typed repeater telemetry requires a matching decoder. The companion profile `usb-companion` requires the separate USB owner described [below](#companion-bridge-and-public-integrations).

### Delivery and storage

The Pi commits compressed captures to a persistent SQLite queue and retries batched HTTPS uploads with backoff. The central service acknowledges each delivery only after PostgreSQL durably commits its receipt and raw response. Replaying the same ID and content is safe. Reusing an ID with different content returns HTTP 409. Parsing runs asynchronously, so an upload acknowledgement can precede dashboard updates. The default Pi queue has a 128 MiB pending-payload budget. A sustained outage can fill it, at which point new captures can be dropped and `spool_dropped` increases.

| Endpoint | Purpose |
| --- | --- |
| `GET /ready` | HTTPS and database readiness check. |
| `POST /v1/ingest` | Collector-authenticated JSON batches, optionally gzip-compressed. Up to 64 records and 8 MiB per batch. A repeater raw capture is limited to 2 MiB. |
| `GET /v1/work` | Returns collection interval overrides and a pending job. The Pi polls approximately every 15 seconds when connected. |
| `GET /v1/companion/sign` and `POST /v1/companion/sign` | Optional companion signature-job fetch and result submission. |
| `POST /v1/repeater-settings` and `GET /v1/repeater-settings/{id}` | Optional position administration using a separate administrator token. |

Collector requests use `X-Mesh-Collector` and `Authorization: Bearer …`. A batch contains `records` with `id`, `command`, `started_at`, `collected_at`, `duration_ms`, `status`, and `raw_b64`. Wire limits, outcomes and allowed commands live in [protocol.py](meshtelemetry/protocol.py) and [database.py](meshtelemetry/database.py).

## What we collect

| Source | Default cadence | Available data |
| --- | --- | --- |
| `stats-core` | 30 seconds | Battery voltage, uptime, TX queue depth, firmware error bits, estimated boot time and reboot events. |
| `stats-radio` | 30 seconds | Noise floor, most recent firmware-reported RSSI and SNR, cumulative RX and TX airtime, and windowed airtime from counter deltas. |
| `stats-packets` | 30 seconds | Total and flood/direct RX and TX counters, RX errors, and valid counter deltas. Resets and plausible wraps are tracked. |
| `log` | 60 seconds | Complete repeater log snapshots, per-record RTC timestamp, RX/TX/TX failure, type, route, packet and payload lengths. RSSI, SNR, score, and one-byte source and destination hash prefixes are captured when present. |
| `neighbors` | 60 seconds | Current table observations, eight-hex-digit prefixes, relative age, estimated last heard time, current and best SNR, and first/last observed history. Operators can attach a verified label with evidence. |
| `clock` | 5 minutes | Repeater UTC clock and estimated offset versus collection time. The firmware reply has one-minute resolution. |
| Inventory | 1 hour | Firmware, board, node name, public key, radio preset, TX power, local and flood advertisement intervals, and duty cycle from the CLI. |
| Pi health | 30 seconds | CPU use, temperature and memory where available, filesystem use, serial state, capture outcomes, queue size/age/drops, last successful upload/log, and upload failures. |
| USB Companion | Inventory every 30 seconds, contacts every 5 minutes, event polling about every 2 seconds under normal conditions | Connection state, firmware, identity and radio settings, infrastructure contacts, last RX and TX request times, buffer overruns, and signed advertisement receptions with path and RF metadata when present. |

The central service retains raw command responses, including failed captures, and derives packet occurrences, hourly rollups, coverage, counter events, neighbour history, and placement metrics. It reconciles complete snapshots in log order so repeated identical entries can count as separate occurrences. A missing EOF, parse failure, clock regression, or discontinuity can leave a coverage gap.

Packet entries dated more than 30 days before the collector captured their log are skipped and counted in a `packet_log_old_entries_ignored` event. The rest of the dump is processed normally. An affected interval shows a coverage gap.

### Reading the evidence

- **Traffic and airtime are measured at your radio.** A zero means the relevant coverage was sufficient to support it. Missing coverage is shown as a gap. A quiet channel can be healthy. Radio RSSI/SNR from a stats poll and RSSI/SNR attached to a packet are different measurements.
- **The repeater log captures summaries.** Packet types and length fields are available. Message text, full packet payloads, and complete paths are absent from the stock log. Correlation uses timing, type, length, and short hashes. The resulting retransmission counts are estimates. A TX line or a companion TX request is evidence of local activity, with end-to-end delivery unverified.
- **Neighbour observations and topology have limited scope.** Relative ages are estimates, and the CLI can expose fewer entries than the internal table. The companion can supply verified advertisements and observed path prefixes. Mapping those prefixes to nodes can be ambiguous. Coverage and relay panels show the observations available to this installation.
- **Packet times come from the radio RTC.** The central server keeps event time, collection time and ingest time distinct. Grafana dashboard definitions currently use Europe/London display time. Compare counts over equivalent coverage and account for clock changes when investigating gaps.

## Install from scratch

### 1. Prepare the hosts and checkout

Use a central Linux machine, a Pi with USB connection to the repeater, and a host or existing service for PostgreSQL with TimescaleDB and Grafana. The central user service and Pi user service use systemd. Use Python 3.11 or later, and SQLite 3.35 or later on the Pi for the queue's `RETURNING` statements. On Raspberry Pi OS, install `git`, `curl`, and `python3-serial` from the OS package manager. On the central host install Git, Python with virtual environment support, curl, OpenSSL 3 for the TLS example below, and PostgreSQL client tools.

Set the central server's stable LAN address or DNS name before issuing its certificate. The Pi needs outbound access to the central HTTPS port, default `8445`. The central server and Grafana need database access. Check time synchronisation on the Linux hosts with `timedatectl status` before testing TLS or comparing radio timestamps. For a fresh storage or Grafana install, follow the instructions for your host and package version. [Install TimescaleDB](https://www.tigerdata.com/docs/get-started/choose-your-path/install-timescaledb) · [Install Grafana](https://grafana.com/docs/grafana/latest/setup-grafana/installation/)

Clone on the central server and Pi as the accounts that will run the services. Run the setup examples from the checkout. Replace the example DNS names, bind IP, and identifiers with yours.

```sh
git clone https://github.com/bartletm/meshcore-utils.git
cd meshcore-utils
git rev-parse HEAD
```

### 2. Create the database and apply migrations

Use a dedicated database. The example uses an owner for migrations, a writer for the service and local admin CLI, and a read-only role for Grafana. In `psql` as the database administrator, run the following once. The `\password` commands prompt for each password. Restrict remote DB access to the intended hosts and use TLS verification where the database service supports it.

```sql
CREATE ROLE mesh_owner LOGIN;
CREATE ROLE mesh_writer LOGIN;
CREATE ROLE mesh_grafana LOGIN;
\password mesh_owner
\password mesh_writer
\password mesh_grafana

CREATE DATABASE mesh_telemetry OWNER mesh_owner;
REVOKE CONNECT ON DATABASE mesh_telemetry FROM PUBLIC;
GRANT CONNECT ON DATABASE mesh_telemetry TO mesh_writer, mesh_grafana;

\connect mesh_telemetry
CREATE EXTENSION IF NOT EXISTS timescaledb;
```

On the central server, prepare the private files and Python environment. Edit each DSN file as a single line of libpq connection parameters with the proper host, port, role, password and TLS settings. Keep the owner DSN with the account that runs migrations. The app's DSN file is `database`. Grafana provisioning reads the independent `grafana-database` file.

```sh
umask 077
mesh_cfg="$HOME/.config/mesh-telemetry"
install -d -m 0700 "$mesh_cfg"
cp -n config/central.json "$mesh_cfg/central.json"
touch "$mesh_cfg/owner-database" "$mesh_cfg/database" "$mesh_cfg/grafana-database"
chmod 0600 "$mesh_cfg/owner-database" "$mesh_cfg/database" "$mesh_cfg/grafana-database"
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-central.txt
```

Example content for `owner-database`. Use `mesh_writer` and `mesh_grafana` with their own passwords for the other files. The hostname must match the DB certificate when using `verify-full`.

```text
host=db.example.net port=5432 dbname=mesh_telemetry user=mesh_owner password='REPLACE_ME' sslmode=verify-full
```

Generate the migration-only config and run the migrations. They are applied in filename order and recorded by full filename in `mesh.migration`. The Timescale step makes `mesh.packet`, `mesh.stat`, and `mesh.collector_health` hypertables.

```sh
python3 - "$mesh_cfg" <<'PY'
import json
from pathlib import Path
import sys

directory = Path(sys.argv[1])
(directory / "owner.json").write_text(json.dumps({
    "database_file": str(directory / "owner-database"),
}) + "\n")
PY
.venv/bin/python -m meshtelemetry.admin --config "$mesh_cfg/owner.json" migrate --timescale
```

Back in `psql` against `mesh_telemetry`, run the grants as `mesh_owner` or the database administrator. The reader list matches the checked-in panels and alert SQL. Grant any newly referenced objects after later migrations.

```sql
GRANT USAGE ON SCHEMA mesh TO mesh_writer, mesh_grafana;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mesh TO mesh_writer;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA mesh TO mesh_writer;
ALTER DEFAULT PRIVILEGES FOR ROLE mesh_owner IN SCHEMA mesh
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO mesh_writer;
ALTER DEFAULT PRIVILEGES FOR ROLE mesh_owner IN SCHEMA mesh
    GRANT USAGE ON SEQUENCES TO mesh_writer;

GRANT SELECT ON
    mesh.alert_status, mesh.collector_health, mesh.command_sample,
    mesh.consumer_contacts, mesh.consumer_relay_hops, mesh.device, mesh.event,
    mesh.external_observation, mesh.infrastructure_registry, mesh.integration_dashboard,
    mesh.inventory, mesh.local_reception_dashboard, mesh.log_snapshot, mesh.map_registration,
    mesh.neighbor_current, mesh.neighbor_observation, mesh.neighbor_scan,
    mesh.neighbor_identity, mesh.neighbor_scans, mesh.neighbor_history, mesh.neighbor_attempt,
    mesh.discovery_history, mesh.discovery_health, mesh.discovery_packet,
    mesh.packet, mesh.packet_hourly, mesh.placement, mesh.placement_metrics,
    mesh.processing_health, mesh.radio_dashboard, mesh.stat, mesh.stat_delta, mesh.status
TO mesh_grafana;
GRANT EXECUTE ON FUNCTION
    mesh.neighbor_summary(text, timestamptz, timestamptz, text, text[]),
    mesh.neighbor_visibility(text, timestamptz, timestamptz, integer, text),
    mesh.airtime(text, timestamptz, timestamptz, integer),
    mesh.traffic(text, timestamptz, timestamptz, integer),
    mesh.retransmissions(text, timestamptz, timestamptz)
TO mesh_grafana;
```

Grafana connects with `mesh_grafana`. Raw response blobs, receipts, diagnostic results, and collector token hashes are outside the reader grants. [PostgreSQL default privileges](https://www.postgresql.org/docs/current/sql-alterdefaultprivileges.html) · [Grafana PostgreSQL data source](https://grafana.com/docs/grafana/latest/datasources/postgres/configure/)

### 3. Configure TLS and start the central service

Use a server certificate with the collector's exact HTTPS hostname or IP in its subject alternative names. Install its certificate chain as `server.pem` and private key as `server.key` in `$mesh_cfg`. Make the public CA certificate available as `ca.pem` to each collector. Keep CA signing keys separate from collector and server credential files.

To bootstrap a new private CA, run the following in the same central shell as above. Set `mesh_dns` and `mesh_ip` for your host first. This one-time example creates a new CA directory. If you already have a CA, issue the server certificate with that CA and retain the existing trust chain.

```sh
mesh_dns=telemetry.example.net
mesh_ip=10.0.0.10
mesh_pki="$HOME/.config/mesh-telemetry-ca"
mkdir -m 0700 "$mesh_pki"

openssl req -x509 -newkey rsa:3072 -noenc -sha256 -days 3650 \
  -subj "/CN=MeshCore Telemetry CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout "$mesh_pki/ca.key" -out "$mesh_pki/ca.pem"
openssl req -new -newkey rsa:3072 -noenc -subj "/CN=$mesh_dns" \
  -keyout "$mesh_cfg/server.key" -out "$mesh_pki/server.csr"
cat > "$mesh_pki/server.ext" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:$mesh_dns,IP:$mesh_ip
EOF
openssl x509 -req -sha256 -days 365 -in "$mesh_pki/server.csr" \
  -CA "$mesh_pki/ca.pem" -CAkey "$mesh_pki/ca.key" -CAcreateserial \
  -extfile "$mesh_pki/server.ext" -out "$mesh_cfg/server.pem"
install -m 0600 "$mesh_pki/ca.pem" "$mesh_cfg/ca.pem"
```

In the copied `central.json`, set `bind` to the central LAN IP and `port` to `8445` or your chosen port. Set `tls_cert`, `tls_key` and `database_file` to the absolute paths to `server.pem`, `server.key` and `database` under `$mesh_cfg`. JSON paths must be expanded literally. The user unit takes the key and DSN from those fixed filenames using systemd credentials. Keep the config paths aligned so the CLI and manual runs use the same sources. Leave optional integrations off for initial commissioning.

```sh
chmod 0600 "$mesh_cfg/central.json" "$mesh_cfg/server.key"
sudo loginctl enable-linger "$(id -un)"
deploy/install-central-user
systemctl --user is-active mesh-telemetry-central-user.service
curl --fail --show-error --cacert "$mesh_cfg/ca.pem" \
  https://telemetry.example.net:8445/ready
```

Expect `{"database":"ready"}`. This checks the database connection and schema. Collector receipt and decoding are verified in step 6. For a dedicated system service, adapt [the central system unit](deploy/mesh-telemetry-central.service), its service account, and its `/etc/mesh-telemetry` config and credential paths.

### 4. Register and start a Pi collector

On the central server, generate one token and register a collector/device pair. The first ID identifies the collector in requests. The second ID identifies the device in Grafana and the admin CLI. Choose unique IDs when adding another radio.

```sh
umask 077
openssl rand -hex 32 > "$mesh_cfg/collector-01.token"
.venv/bin/python -m meshtelemetry.admin --config "$mesh_cfg/central.json" \
  register collector-01 repeater-01 "Example repeater" \
  --profile repeater-a292187 --token-file "$mesh_cfg/collector-01.token"
```

On the Pi, give the service account serial access, then log out and back in to apply the group change. Connect the data-capable USB cable and choose its stable device path. `auto` is suitable when exactly one usable USB by-id device exists. The repeater CLI uses 115200 baud, 8N1, and USB CDC. Exactly one process should own the port.

```sh
sudo apt install git curl python3-serial
sudo usermod -aG dialout "$(id -un)"
sudo loginctl enable-linger "$(id -un)"
ls -l /dev/serial/by-id/
```

From the Pi checkout, copy the config template. Transfer the registered token and central CA certificate securely into `$edge_cfg/collector.token` and `$edge_cfg/ca.pem` with mode `0600`. On the Pi, set the config's `collector_id`, `serial` and `central_url` to the registered ID, chosen USB path and central HTTPS URL. Set `ca_file` and `token_file` to the absolute paths to those two private files. Set `spool` to the absolute path to `$edge_state/spool.sqlite3`.

```sh
umask 077
edge_cfg="$HOME/.config/mesh-telemetry/edge"
edge_state="$HOME/.local/state/mesh-telemetry-edge"
install -d -m 0700 "$edge_cfg" "$edge_state"
cp -n config/collector.json "$edge_cfg/collector.json"
```

The template enables packet logging and rotates at `12288` bytes for the stock P1-Pro. Review the threshold for other supported hardware. The stock logging behaviour is described [below](#unattended-packet-log-rotation).

```sh
curl --fail --show-error --cacert "$edge_cfg/ca.pem" \
  https://telemetry.example.net:8445/ready
deploy/install-edge-user
systemctl --user is-active mesh-telemetry-edge-user.service
journalctl --user -u mesh-telemetry-edge-user.service -n 30 --no-pager
```

For an existing system collector, run `deploy/install-edge-user --migrate-system` as the future serial owner. It expects the old service to be active and the destination spool to be absent. It copies the old configuration, token, CA and SQLite queue with restricted permissions and switches service ownership. For a fresh system unit instead, create the `mesh-collector` account with serial access, then use `sudo deploy/install-edge /private/collector.json /private/collector.token /private/ca.pem` with the template's system paths. The system unit supplies the token through systemd credentials.

For interchangeable radios on a user-service collector, register each repeater independently and prepare a configuration for each with its own collector ID, exact `/dev/serial/by-id/` path, token file and SQLite spool. Run `systemctl --user edit mesh-telemetry-edge-user.service` and supply a drop-in with the two configurations:

```ini
[Service]
ExecStart=
ExecStart=/usr/bin/python3 -B -m meshtelemetry.edge --config %h/.config/mesh-telemetry/edge/first.json --config %h/.config/mesh-telemetry/edge/second.json
```

Restart the user service after saving the drop-in. It selects a connected radio and switches collectors when the other radio replaces it. If both radios are connected, it retains the current selection, or selects the first attached radio in configuration order at startup. Each repeater retains its own telemetry history and pending spool. A connected radio can also be selected at boot.

### 5. Provision Grafana and notification routing

In Grafana **org 1**, create an organisation Admin service-account token for provisioning and save its value to `$mesh_cfg/grafana.token` with mode `0600`. Supply a DB DSN for the reader role in `grafana-database`, with explicit `host`, `port`, `dbname`, `user`, `password` and the correct `sslmode`. Grafana must be able to reach the DB and validate its certificate if verification is enabled. For a custom PostgreSQL CA, configure Grafana's trust or the datasource TLS fields. [Grafana service accounts](https://grafana.com/docs/grafana/latest/administration/service-accounts/) · [PostgreSQL TLS options](https://grafana.com/docs/grafana/latest/datasources/postgres/configure/)

```sh
.venv/bin/python grafana/provision.py \
  --url https://grafana.example.net \
  --token-file "$mesh_cfg/grafana.token" \
  --database-file "$mesh_cfg/grafana-database" \
  --postgres-version 1700
```

Set `--postgres-version` to your server's major version in Grafana form, for example `1600` for PostgreSQL 16. The script creates or updates the source UID `mesh-telemetry-postgres`, checks its health, and publishes four dashboards and 17 alert rules in the **MeshCore** folder. It replaces the definitions with the checked-in versions. For manual provisioning, create the same datasource UID and import the [dashboards](grafana/dashboards). Create the folder with UID `meshcore` and place the [alert file](grafana/meshcore-alerts.json) in Grafana's alerting provisioning directory. The optional `--bootstrap-credentials` mode reads a private file with `username:` and `password:` lines and creates a 30-day Admin provisioning token when the target token file is absent.

Rules cover collector and radio freshness, USB, battery, reboots, error flags, queues, RX errors, airtime, packet logs, clock skew, central processing, and external publication. Set a Grafana contact point and verify the notification policy routes MeshCore alerts to it. Test the contact point as part of commissioning. Grafana keeps evaluating the provisioned rules independently of the provisioning token. [Configure Grafana notifications](https://grafana.com/docs/grafana/latest/alerting/configure-notifications/)

### Optional private MeshCore MCP service

The read-only MCP service uses the same PostgreSQL reader as Grafana. It exposes repeater status, reception summaries and comparisons, Grafana annotations, neighbour observations and placement history. Its original-resolution tools page individual log packets, statistics polls, neighbour table scans (including empty scans) and log-coverage snapshots. The time-series tool aligns noise, log activity, error/packet counter rates, uptime and airtime in configurable buckets of at least 30 seconds. Bucket estimates prorate counter deltas across overlapping polling intervals. Use the original observations for precise timing analysis.

The repeater CLI log records routing mode and optional one-byte source/destination hashes. These bytes are ambiguous and do not identify an individual RF transmitter. The separate companion receiver records verified infrastructure advertisements with full packet hashes, origin public keys and relay paths. The MCP service identifies the capturing receiver explicitly. Historical inventory shows observed values and changes, with experiment annotations supplying manually recorded settings such as RX boost.

A local history exporter refreshes a private, atomic SQLite snapshot every five minutes using the collector database role in a read-only transaction. It selects only decoded, retained repeater inventory commands and infrastructure advertisement metadata, excluding raw payloads and coordinates. The MCP process opens the snapshot read-only and continues to use the PostgreSQL reader for ordinary telemetry. Inventory and advertisement history follow the source retention windows. Queries use UTC time ranges, return coverage when applicable and paginate large raw results using the returned start/end and next_cursor. The service listens on loopback for a private Secure MCP Tunnel.

On the central server, save the Grafana base URL to `$mesh_cfg/mcp-grafana-url`, the private tunnel ID to `$mesh_cfg/mcp-tunnel-id` and its non-admin runtime key to `$mesh_cfg/mcp-tunnel.token`. Keep these files at mode 0600. Install the official OpenAI tunnel client separately, then run:

```sh
deploy/install-mcp-user /path/to/tunnel-client
mcp_program="$HOME/.local/share/mesh-telemetry/mcp"
"$mcp_program/.venv/bin/python" "$mcp_program/run-mcp-tunnel.py" configure
systemctl --user enable --now mesh-telemetry-mcp-tunnel.service
"$mcp_program/.venv/bin/python" "$mcp_program/run-mcp-tunnel.py" doctor
curl --fail http://127.0.0.1:8778/readyz
```

The installer enables the MCP history refresh timer and populates the initial snapshot. The server listens at `http://127.0.0.1:8777/mcp` and the tunnel health endpoint uses port 8778. Refresh the ChatGPT connector tool list after a server upgrade. Add the running private tunnel as a custom MCP server in the associated ChatGPT workspace. See [Secure MCP Tunnels](https://developers.openai.com/api/docs/guides/secure-mcp-tunnels).

### 6. Verify end to end

- Check `/ready` from both central and Pi with the correct CA. Check the installed units report `active` and `enabled`. Verify the Pi reconnects and the enabled user services start again on reboot when you can schedule a maintenance window.
- In **Network Observability**, select the new repeater. Verify collector and repeater report **Online**, last contact and core sample advance, battery/uptime appear, and a recent complete log is visible. A quiet mesh can return a complete empty log. If RF activity is present, confirm at least one fresh packet record with a plausible UTC timestamp.
- Verify the SQLite queue drains after the server acknowledges delivery and the drop count is stable. Check the next scheduled rotation in device events if the snapshot reaches its threshold. Verify packet logging continues afterwards.
- Verify **Coverage and Placement Analysis**, **Consumer** and the MeshCore rule group load successfully. Companion-only panels will populate after the optional bridge is installed and has heard relevant traffic.

These queries check collection and processing. Run them against `mesh_telemetry` as the Grafana reader.

```sql
SELECT device_id, collector_id, collector_status, repeater_status,
       last_contact, last_core, last_full_log, log_bytes, log_transition
FROM mesh.status ORDER BY device_id;

SELECT * FROM mesh.processing_health;
```

## Daily operation

### Dashboards and diagnostics

| Dashboard | Use |
| --- | --- |
| **Network Observability** | Collector and repeater health, packet and airtime rates, packet explorer, signal, neighbours, device events, radio inventory, public visibility, and integration queues. |
| **Neighbour Observability** | Direct neighbours, probe coverage, signal, timing-based response yield and experiment comparisons. |
| **Coverage and Placement Analysis** | Compare test sessions against a baseline using observed uptime, coverage-normalised traffic, signal distributions, and sample sizes. |
| **Consumer** | Daily text packet estimates, receiving activity, infrastructure contacts and relay hops from verified advertisements. Review the evidence limits before treating these as end-to-end counts. |

Keep Grafana access restricted to the intended operators. The Consumer map can show coordinates carried in received advertisements even with external publication disabled.

Define a local shortcut for the installed admin CLI on the central server.

```sh
meshctl() (
  cd "$HOME/.local/share/mesh-telemetry/central" || exit
  .venv/bin/python -m meshtelemetry.admin \
    --config "$HOME/.config/mesh-telemetry/central.json" "$@"
)
meshctl --help
meshctl configure collector-01 --log 60 --neighbors 60
meshctl diagnose collector-01 stats-core
meshctl diagnostic-result JOB_UUID
meshctl alert-config repeater-01 --battery-low-v 3.5 --tx-limit-pct 10 --log-warning-bytes 12288
meshctl label-neighbor repeater-01 AABBCCDD "Verified repeater name" \
  --evidence "Compared with the operator's full public key"
```

Replace `JOB_UUID` with the ID returned from `diagnose`. Diagnostic jobs expire after five minutes and are limited to the read-only polling commands. The CLI rate-limits submissions per collector. Use `log` for a fresh non-destructive dump. Runtime collection intervals are per collector, in seconds. If central is unavailable at startup, the Pi uses the config's `intervals` and defaults. A running Pi uses the latest overrides it has fetched.

To rotate a collector token, create the replacement file privately, run `meshctl rotate-token collector-01 --token-file /private/new.token`, securely replace the matching file on the Pi, and restart its collector. Expect uploads to retry until both ends agree. The queue remains on disk.

### Zero-hop neighbour monitoring

The serial owner polls `neighbors` locally every 60 seconds, even with discovery disabled. A successful empty table has count zero. A failure has a null count and a status in `mesh.neighbor_scans`. The collector and its USB by-id path represent a physical receiver. Assign a distinct device and collector to each radio. The independently collected companion advertisements provide verified names when only one known key matches. Ambiguous prefixes remain unresolved.

Apply migration 009 and the grants above before updating central, the edge service and MCP. Existing collector overrides take precedence over the one-minute default. Set each older override to 60 seconds. Enable packet logging and use exact USB paths. Discovery starts disabled. Use the installed admin shortcut above. Replace both collector IDs with the interchangeable radios on one serial owner.

```sh
meshctl discovery once --collectors collector-01 collector-02
meshctl discovery status
# After verifying the first cycle in the discovery log
meshctl discovery enable
meshctl discovery diagnostic --interval 10 --duration 120
meshctl discovery diagnostic --interval 15
meshctl discovery normal
meshctl discovery disable
```

A manual request expires after 60 seconds. A grant expires after 20 seconds. Central reserves one slot across collectors in PostgreSQL before replying to the edge. A lost grant, failed command or reboot consumes the slot. A manual grant moves the next scheduled slot. Diagnostic duration is in minutes and defaults to two hours. Normal scheduling adds uniform jitter of up to two minutes to 30 minutes, plus the collector check-in delay. Expired diagnostics revert to normal. `disable` cancels pending scheduling. An already issued grant can still run.

The central guard requires a continuous hour of same-epoch radio counters, intervals at most 90 seconds, fresh core and radio readings, a plausible boot time, and no counter discontinuity. The Pi checks live firmware, queue, airtime and duty limit before submitting a probe. It uses the full interval crossing the hour boundary plus two seconds of headroom for integer counters and the final USB read. The ceiling is the lower of 8% and the configured duty cycle. Expect skips after swaps and outages until coverage recovers.

The supported Heltec V4.3 `v1.19.0-a292187` and SenseCAP Solar `dev-0e18fc8` builds use a single direct type 11 zero-path request. The 10-byte payload has control byte 0x80, repeater filter, random four-byte tag and zero since-time. Replies have 38 bytes comprising type, request SNR in quarter dB, echoed tag and full public key. Add two wire bytes in each direction. At 62.5 kHz, SF8, CR 4/8, explicit header, CRC and 32 preamble symbols, estimated airtime is 312.32 ms per request and 541.696 ms per response. The dispatcher debits TX airtime from its replenishing budget. Responders apply a shared four-request fixed window of 120 seconds before checking the filter, with randomized reply delay. A hidden node or a node with forwarding disabled may remain silent.

The firmware accepts matching full-key responses for 60 seconds from command execution. Their receive SNR and local heard time enter the same 50-slot table used by zero-path repeater adverts. The USB reply stops adding rows once its length reaches 134 characters. The monitor scans before transmission, after about two seconds, then roughly every five seconds through the closing scan. Complete cycles require a unique prompt TX log, continuity, complete log coverage and scan gaps at most 12 seconds. Truncated tables and uncertain TX are excluded. The 60-second window begins at submission, so delayed TX reduces the useful listening period.

`mesh.neighbor_history` estimates reception time from collector UTC minus integral age. It suppresses repeated estimates within three seconds and stale changes predating the previous scan. Rapid updates can merge. Clock steps, collisions and missing scans limit precision. Active means a probe-window association. A probable reply requires a table change in a covered window and a response-shaped control RX after TX. Passive identifies outside-window observations. Either can have unknown origin. Stock logs omit the tag and responder key, so per-peer RSSI, outbound SNR, exact latency and confirmed percentages remain null. The raw control log retains candidate RSSI and radio-clock times. A per-peer attempt requires an eligible cycle after the peer was first seen on that receiver. Missing telemetry, skipped requests and earlier history supply no denominator.

Use placements and configuration events for receiver comparisons. The neighbour dashboard includes an alternative covered-hour calculation excluding direct 12/40-byte control shapes. This conservative filter can also exclude other nodes' discovery traffic. The original counters measure total activity.

MCP exposes `get_neighbor_inventory`, `get_neighbor_receptions`, `get_discovery_cycles`, `get_discovery_responses`, `get_neighbor_reliability`, `get_neighbor_visibility`, `compare_neighbors` and `get_discovery_health`. Supply UTC ISO timestamps, a receiver ID and optional eight-digit prefix where applicable. Keep start and end fixed across pages and pass `next_offset` as `offset`. Raw `get_neighbor_scans` uses its existing cursor. The server remains read-only.

For rollback, disable discovery, allow any issued window and pending uploads to finish, restore the previous edge files and restart the collector. Restore central and MCP files and restart those services. Remove the new dashboard if needed. Keep the additive schema and collected history. Earlier versions continue to use their original tables.


### Unattended packet-log rotation

The Pi checks log size at each scheduled dump. At the configured threshold, it requires a complete response including EOF, durably commits the final dump to SQLite, immediately requests `log erase`, then reads back the log. Logging stays enabled through the erase. If a restart or timeout intervenes, the Pi resolves the pending rotation by checking the retained log before issuing a new erase. Central receives the archived dump and confirmed rotation marker in order. Grafana records `packet_log_rotated` and shows a coverage gap around the boundary.

A write between the final dump and the erase can still be lost because stock firmware exposes separate operations. A full local queue or incomplete dump postpones the erase. The Pi can rotate during central outages while the local queue has space. An outage long enough to fill the Pi queue can eventually leave the repeater flash log full as well. Firmware logging is volatile on reboot. The Pi starts it on reconnect, and central can request a restart of logging after observing a reboot. Set `log_rotate_bytes` to zero to disable new rotations. [Stock repeater logging commands](https://docs.meshcore.io/cli_commands/#logging)

On the verified P1-Pro build the log shares a 28 KiB internal filesystem with other data, so the effective log capacity is lower. The 12 KiB threshold leaves headroom for traffic between polls. A stale seemingly complete dump can be a symptom of full flash even while counters continue rising. [Repeater implementation](https://github.com/meshcore-dev/MeshCore/blob/a292187/examples/simple_repeater/MyMesh.cpp) · [Internal filesystem](https://github.com/meshcore-dev/Adafruit_nRF52_Arduino/blob/d541301665b40959682252911e57b11df3ee651a/libraries/InternalFileSytem/src/InternalFileSystem.cpp)

### Placement tests

Choose distinct labels and record the antenna, mounting height and changes. Start a new session before moving the radio, and finish it when the comparison window ends. Use offset-qualified ISO 8601 timestamps for historical sessions.

```sh
meshctl placement-start repeater-01 "Loft" --antenna "Stock antenna" --height 5.2
meshctl annotate repeater-01 antenna_change --notes "Changed orientation to vertical"
meshctl placement-finish repeater-01 --notes "Finished comparison before sunset"
meshctl placement-list repeater-01
```

Choose a baseline in the placement dashboard. Compare rates per covered hour, sample sizes, signal distributions, and availability. Traffic can change between sessions without any placement change.

### Optional repeater position administration

Use `umask 077` and `openssl rand -hex 32 > "$mesh_cfg/repeater-control.token"` to create a separate administrator token. Set `repeater_control_token_file` in private `central.json` to its absolute path and restart central. The endpoint accepts one active job per supported collector and requires a recent position-capable check-in. A read request has JSON `{"collector":"collector-01"}`. A write adds a `position` object with numeric `latitude` and `longitude` together, up to six decimal places. The collector writes and verifies both values and attempts to restore the old pair after a failed write.

```sh
mesh_control_header=$(mktemp)
chmod 0600 "$mesh_control_header"
printf 'Authorization: Bearer %s\n' "$(cat "$mesh_cfg/repeater-control.token")" \
  > "$mesh_control_header"
curl --fail-with-body --cacert "$mesh_cfg/ca.pem" \
  -H "@$mesh_control_header" -H 'Content-Type: application/json' \
  --data '{"collector":"collector-01"}' \
  https://telemetry.example.net:8445/v1/repeater-settings
# Replace JOB_UUID with the returned ID.
curl --fail-with-body --cacert "$mesh_cfg/ca.pem" \
  -H "@$mesh_control_header" \
  https://telemetry.example.net:8445/v1/repeater-settings/JOB_UUID
rm -f "$mesh_control_header"
```

The optional `advertise: true` inside the position object asks for a **local zero-hop RF advertisement** after verified coordinates, when the existing location policy is `prefs`. An acknowledged command confirms the firmware accepted the request. Only use it with coordinates approved for RF disclosure. Coordinate responses and job results are private. Use an optional job UUID in request field `id` to retry the same operation safely.

## Companion bridge and public integrations

### Connect an existing USB Companion owner

The bridge relies on a separate `meshcore-companion.service` installation at `~/dev/heltec` with a working Python environment, `companion_service.py`, and `state/api.token`. The service owns the Heltec serial port and exposes an authenticated loopback API for health, identity, radio settings, contacts and events. The owner application and its installation are a prerequisite from the companion project. Save its source revision and local config in the deployment inventory. [The bridge installer](deploy/install-companion-bridge) checks and applies [the signing patch](deploy/companion-integration.patch) to a compatible owner or detects that it is already applied.

Generate a separate collector token and use `meshctl register collector-02 companion-01 "Example USB Companion" --profile usb-companion --token-file /private/collector-02.token` on central. Clone the MeshCore Utils repo on the companion host. Supply a private bridge config with the fields below. Set the radio values to match the owner's RF preset and use the companion's own full 64-hex-digit public key. Copy the collector token and public central CA securely to that host.

```json
{
  "local_port": 8765,
  "local_token_file": "/home/operator/dev/heltec/state/api.token",
  "central_url": "https://telemetry.example.net:8445",
  "collector_id": "collector-02",
  "central_token_file": "/home/operator/dev/heltec/state/central-collector.token",
  "ca_file": "/home/operator/dev/heltec/state/central-ca.pem",
  "cursor_file": "/home/operator/dev/heltec/state/central-bridge-cursor.json",
  "receiver_key": "REPLACE_WITH_THE_COMPANION_PUBLIC_KEY",
  "radio": {"freq": 869.618, "bw": 62.5, "sf": 8, "cr": 8}
}
```

`local_port` is an example. Use the port configured in your existing owner. Run the installer as the owner account and enable lingering if needed.

```sh
deploy/install-companion-bridge /private/bridge.json /private/collector-02.token /private/ca.pem
systemctl --user status meshcore-companion.service mesh-telemetry-companion-bridge.service
journalctl --user -u mesh-telemetry-companion-bridge.service -n 30 --no-pager
```

The bridge sends selected infrastructure contacts and advertisements plus status metadata. Companion chat history remains with the owner. The event cursor advances only after acknowledgement of the relevant batch. A sustained outage can overrun the owner's bounded ring. Watch `buffer_gaps`. The USB owner's connection and TX-request status have separate meanings from RF transmissions.

### Enable private-channel mention replies

After joining the private channel on the USB Companion, use `deploy/install-companion-mentions PRIVATE_CONFIG` on the companion host. Supply JSON with `node` and `sender` set to the radio's name and the sender's exact display name, `channel` set to the private channel's name, `slot` set to its numeric device slot, `key_sha256` set to the SHA-256 hex digest of the 16 decoded key bytes, and `timezone` set to an IANA time zone such as `Europe/London`. The installer saves this configuration under `state/mention-replies.json` and restarts the existing companion service. Keep the configuration with the companion's private state.

A message from the configured sender containing `@Radio Name` or `@[Radio Name]` in that channel queues a reply with the companion's local receipt time, including seconds, and the original message body in quotes. The quote ends with an ellipsis if the full reply exceeds one MeshCore message. MeshCore carries the sender display name as text within a group message. The service verifies the channel name and key, then submits the reply to the radio immediately. To disable replies, remove `state/mention-replies.json` and restart `meshcore-companion.service`.

To also echo direct messages from one saved Companion contact, add its full 64-character public key as `direct_public_key` in the private config and rerun the installer. Each plain-text DM from that contact gets the same timestamped quote in its DM conversation, with truncation when needed to fit one message. The service submits automatic DM and group replies as soon as it verifies the destination. The radio schedules each transmission.

### Review and enable public integrations

Use [config/integrations.json](config/integrations.json) as the example for an `integrations` object in private `central.json`. The example has public checks, publishers and location sharing disabled. Populate `repeater_keys` with all owned repeater keys that need protection, including ones that are not yet registered in central. Set the three-letter region code for LetsMesh. The configured region can itself reveal a general area.

1. Inspect the eligible payload for each destination. The preview reads central storage and can contain original signed advertisement bytes, identity and a location. Keep previews private.
2. Keep `publish_repeater_location` and `publish_observer_location` false unless exact public coordinates have been approved. The map requires signed coordinates. The system skips protected location-bearing adverts because their coordinates cannot be altered without invalidating the signature. Enabling observer coordinates also requires `observer_public_location` as a latitude/longitude pair.
3. Enable `public_read_checks` if you want status lookups. Enable `map_enabled` and/or `letsmesh_enabled` only when you intend to publish. Optional LetsMesh account linking uses `owner_email_file` at mode `0600` and optionally `owner_key`.
4. Restart the central service. In **Network Observability → Radio inventory and public visibility**, check pending, last success, last public check and any errors. Turning either publisher off and restarting disables that destination.

```sh
key=REPLACE_WITH_REPEATER_PUBLIC_KEY
meshctl integration-preview map --key "$key"
meshctl integration-preview letsmesh --key "$key"
```

The map uses the original verified advertisement and a hardware-signed upload request. LetsMesh uses the EU MQTT WebSocket broker over TLS, hardware-signed authentication, the receiver's identity, signed packet bytes, and reception metadata. Central verifies signatures and sends through separate queues with backoff. Counts and acknowledgement from one publisher are separate from public index visibility. A missing public entry may mean the repeater's signed advert has not reached an observer, is ineligible, or has not yet appeared in the index. [MeshCore Map uploader](https://github.com/recrof/map.meshcore.io-uploader) · [LetsMesh onboarding](https://analyzer.letsmesh.net/observer/onboard)

## Troubleshooting and recovery

| Symptom | Checks |
| --- | --- |
| **Collector Offline** | Check power, the current DHCP reservation/IP, Wi-Fi or Ethernet, and `systemctl --user status mesh-telemetry-edge-user.service`. Verify lingering and that the service is enabled. Test `/ready` from the Pi. |
| **Collector Online, repeater Unavailable** | Inspect USB data cable, `/dev/serial/by-id/`, `dialout` membership and process ownership. Review serial backoff/timeouts in the journal. Compare `last_contact` with `last_core`. |
| **HTTPS 401 or TLS error** | Check collector ID and matching token, trusted CA, expiry, hostname/IP SAN and host clock. A CA or SAN change needs an updated collector trust/config. |
| **HTTPS 503 or queue growing** | Check `/ready`, central logs, writer connectivity and DB grants. Check `mesh.processing_health` for pending decode work and queue age/drops on the Pi. Use central receipts and raw-response status to trace delivery. |
| **Counters rising, packet log stalled** | Check last complete snapshot, log bytes, EOF/parse warnings, `packet_log_erase_requested` in the Pi journal, and `packet_log_rotated` in device events. Check the Pi queue has space and the rotation threshold is set. Preserve a complete durable dump before any manual intervention. |
| **Grafana blank or alert errors** | Test datasource health and grants, repeater selector, time range, radio clock and recent coverage. Central and collector status can be healthy while a quiet radio has no new records. |
| **Missing public map entry** | Verify the repeater name/key, local and flood advert timing and observed activity. Inspect location policy and private preview, verify the companion heard a signed advert and check external visibility and queue status. An RF advert can be received and published by third parties, so confirm the coordinates are approved before transmitting a location-bearing advert. |

Run the matching journal query on the host that owns the service.

```sh
journalctl --user -u mesh-telemetry-central-user.service -n 80 --no-pager
journalctl --user -u mesh-telemetry-edge-user.service -n 80 --no-pager
journalctl --user -u mesh-telemetry-companion-bridge.service -n 80 --no-pager
```

If serial replies need an isolated commissioning check, stop the active edge service first so the probe can open the port exclusively, then restart the service. The probe accepts the diagnostic read-only command list.

```sh
(
  systemctl --user stop mesh-telemetry-edge-user.service || exit
  trap 'systemctl --user start mesh-telemetry-edge-user.service' EXIT
  python3 -m meshtelemetry.probe --serial auto ver 'get radio' stats-core
)
```

### Backups and restores

Keep an access-controlled deployment inventory with host addresses, service account names, routing/certificate names, device and collector IDs, serial paths, active Git revisions, database and Grafana versions, role names, service/config paths, backups, and references to credentials in your secret store. Record where the companion owner source is kept. The public repository carries config examples, migrations and dashboard definitions. Keep the live inventory, coordinates, credentials, private keys and telemetry in private storage.

- **Central database** — Back up the complete TimescaleDB database plus role definitions/grants. Preserve device registrations, receipt UUIDs, raw data, and reconciliation state together. Record PostgreSQL and TimescaleDB versions. Restore in an isolated compatible database first. For a logical restore, use the documented TimescaleDB pre/post-restore procedure around `pg_restore` and verify the schema and registrations before repointing central and Grafana. [TimescaleDB logical backups](https://www.tigerdata.com/docs/deploy/self-hosted/backup-and-restore/logical-backup)
- **Central service** — Back up private `~/.config/mesh-telemetry` config and credential references separately. Preserve the CA and recovery access to its signing key. Deploy the recorded code revision, start central against the restored DB, and verify `/ready`. Keep only one central writer service pointed at the restored production endpoint during the cutover.
- **Pi collector** — Preserve `~/.config/mesh-telemetry/edge` and `~/.local/state/mesh-telemetry-edge/spool.sqlite3`. Use a consistent SQLite backup or stop the collector before preserving the spool and any journal sidecar. Restore the same identity, token, and owner permissions before starting the replacement. Bring up one serial owner and verify queued UUIDs can drain. Preserve the companion owner state and bridge cursor together when replacing a companion host.
- **Grafana** — Back up its own data and notification configuration, including contact points, policies, and locally made edits. Recreate the MeshCore reader datasource and provision the dashboards/rules from the corresponding repository revision. Verify panel queries and a test notification.

Retention runs centrally. Defaults are 30 days for processed raw responses and expired diagnostic data, 180 days for individual packet and advertisement observations, 730 days for statistics, health, rollups and related history, and 400 days for delivery receipts. Configure retention under `retention` in `central.json`. Receipt retention must cover raw and packet retention and at least 365 days. Use backups to preserve history beyond online retention.

### Upgrade and rollback

Record the current Git commit on each host. Back up the database and private files before upgrades. Run migrations as the owner first, grant any new objects, reinstall or restart central, then update the collectors and companion bridge as needed. Re-provision Grafana after updating its exported definitions. Keep collector configs and spools in place so they can resume. Confirm readiness, fresh packets, and queue drain after the upgrade. Roll back code to a known compatible commit. Use the database backup if a schema change makes the older code incompatible.

## Development and maintenance

| Path | Responsibility |
| --- | --- |
| [meshtelemetry/](meshtelemetry) | Edge queue and serial I/O, HTTPS protocol, central processing, admin CLI, repeater position controls, and companion/integration code. |
| [sql/](sql) | Durable storage, TimescaleDB setup, reconciliation support, status and alert views, and analysis queries. |
| [deploy/](deploy) | systemd units, installers and optional owner-service patch. |
| [config/](config) | Versioned templates to copy into private service configuration. |
| [grafana/](grafana) | Dashboard and alert generators, generated definitions and provisioning CLI. |
| [tests/](tests) | Decoder, serial emulation, spool and rotation recovery, authenticated ingest, positions and companion integration tests. |

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-central.txt -r requirements-edge.txt
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python grafana/build.py
.venv/bin/python grafana/alerts.py
```

To run the database-backed cases, set `MESH_TEST_DSN` to a disposable PostgreSQL database with migration privileges, then rerun the test command. The suite writes test registrations and data and includes a deliberately failed storage connection. The tests can run against plain PostgreSQL. When commissioning TimescaleDB, also check the three hypertables.

When changing a collected command, configuration field, migration, installer, dashboard or alert, update the matching README sections and example commands in the same commit. Regenerate and commit the Grafana JSON after changes to its generator. Keep applied migrations immutable and add new migration files for subsequent schema changes.
