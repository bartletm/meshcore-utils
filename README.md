# MeshCore Utils

Collect and analyse MeshCore repeater and USB Companion telemetry, manage repeater diagnostics, and provision Grafana dashboards and alerts.

A Raspberry Pi collects raw serial responses from the repeater. Its systemd user service runs Python, pyserial and a bounded SQLite queue. It sends outbound HTTPS to the central server, which handles parsing, packet history, counters, coverage, configuration and diagnostics. The repeater performs its own LoRa activity independently.

Grafana provisioning installs the **Network Observability**, **Coverage and Placement Analysis**, and **Consumer** dashboards, along with the MeshCore alert rules.

## Operating the deployment

The central service can run as a systemd user unit with lingering enabled. Grafana uses a read-only `mesh-telemetry-postgres` data source. The `mesh_telemetry` database has its own roles and schema. Packet, statistics and collector health tables are TimescaleDB hypertables.

```sh
systemctl --user status mesh-telemetry-central-user.service
curl --cacert ~/.config/mesh-telemetry/ca.pem https://telemetry.example.net:8445/ready
```

On the Pi:

```sh
systemctl --user status mesh-telemetry-edge-user.service
journalctl --user -u mesh-telemetry-edge-user.service -n 50
ls -lh ~/.local/state/mesh-telemetry-edge/
```

Use the repeater's persistent path under `/dev/serial/by-id/`, or set the serial device to `auto` for a single USB radio. USB CDC was verified at 115200 baud, 8N1 and no flow control. DTR identifies the host to the firmware. The collector takes exclusive serial ownership and reconnects with backoff. The default poll intervals are 30 seconds for statistics and health, 60 seconds for packet logs, five minutes for neighbours and the device clock, and one hour for inventory. The central service can override intervals per collector. A newly provisioned collector applies its initial local configuration if the server is unreachable.

### Local administration

Run these commands on the central server. The alias is for the examples in this section.

```sh
cd ~/.local/share/mesh-telemetry/central
meshctl() { .venv/bin/python -m meshtelemetry.admin --config "$HOME/.config/mesh-telemetry/central.json" "$@"; }
meshctl configure collector-01 --log 60 --neighbors 300
meshctl diagnose collector-01 stats-core
meshctl diagnostic-result JOB_UUID
meshctl alert-config p1-pro --battery-low-v 3.5 --tx-limit-pct 10 --log-warning-bytes 12288
```

Diagnostics use an allowlist and share the serial queue with scheduled work. Jobs expire after five minutes and manual requests are rate-limited per collector. They can return a serial error if the repeater is disconnected. Automatic packet-log erasure runs locally on the Pi through the serial queue. Active discovery, adverts, log erasure, counter reset, factory reset, firmware changes and arbitrary commands are outside the diagnostic allowlist.

### Packet-log rotation

The Pi rotates the stock P1-Pro packet log at 12 KiB. `log_rotate_bytes` in `~/.config/mesh-telemetry/edge/collector.json` controls the local threshold. Set it to zero to disable new rotations. Every rotation requires a complete dump with EOF and a synchronous SQLite commit. The Pi then sends `log erase` immediately and checks the file again. Logging remains enabled throughout. A packet written between the dump and erase can still be lost because the stock firmware exposes separate commands. [Repeater logging commands](https://docs.meshcore.io/cli_commands/#logging)

The Pi can rotate during a the central server outage as long as the local queue has room. If the dump is incomplete or the queue cannot accept it, the Pi waits for a later collection. After an interrupted erase, the Pi checks what the repeater retained before attempting another rotation. the central server receives the archived dump followed by a rotation marker, records the event, and leaves a coverage gap around the erase. Look for `packet_log_rotated` in the Grafana device events table.

The Grafana rules use the existing notification policy. Their thresholds are per repeater. Use `meshctl alert-config --help` to see allowed settings. A low-traffic mesh can be healthy. Freshness, successful log coverage and packet counts are separate signals.

### Placement tests

Use any location label. Suggested labels are Computer room, Upstairs windowsill, Loft, Garden and Outdoor elevated position. Set antenna, measured or estimated height in metres and optional notes. For past sessions use `--start` and `--end` with ISO 8601 timestamps including offsets.

```sh
meshctl placement-start p1-pro "Loft" --antenna "P1-Pro stock antenna" --height 5.2
meshctl annotate p1-pro antenna_change --notes "Changed antenna orientation to vertical"
meshctl placement-finish p1-pro --notes "Finished comparison before sunset"
meshctl placement-list p1-pro
```

Choose the repeater and baseline in the placement dashboard. Packet rates use seconds of contiguous parseable log coverage within the session. Counts, sample sizes and availability belong alongside the RSSI and SNR comparison. Natural changes in mesh traffic can change the counts even when the mounting position is unchanged. For local neighbour labels backed by independently verified evidence:

```sh
meshctl label-neighbor p1-pro AABBCCDD "Verified repeater name" --evidence "Compared with the operator's full public key"
```

## Install or add a collector

1. On the storage server, provision a dedicated database with TimescaleDB, a schema owner, a restricted writer and a read-only Grafana role. Apply the numbered migrations with the owner through `python -m meshtelemetry.admin --config /path/to/owner-config.json migrate --timescale`. The config must reference the owner DSN through `database_file`. The runtime writer needs USAGE on `mesh`, SELECT, INSERT, UPDATE and DELETE on its tables, and USAGE on its sequences. Grant Grafana USAGE on `mesh` and SELECT on the tables and views referenced in `grafana/build.py` and `grafana/alerts.py`. Keep raw responses, diagnostics, collector secrets and receipts outside the Grafana role. Use separate 0600 DSN files.
2. Create or issue a server certificate with the central service DNS name or IP in its SAN. Place `central.json`, `server.pem`, `server.key` and the writer DSN file `database` in a private config directory. To install the user unit, use `~/.config/mesh-telemetry`, copy `config/central.json` into that private directory, then set the bind address and credential paths, run `deploy/install-central-user` and ensure the systemd user manager has lingering enabled. For a dedicated system deployment, use `deploy/mesh-telemetry-central.service`, create the `mesh-central` system account, place the code and a virtualenv with `requirements-central.txt` in `/opt/mesh-telemetry/central`, and place the service configuration and credential sources under `/etc/mesh-telemetry`. Bind to a private address and allow port 8445 from the permitted collector networks.
3. Create a fresh random collector token in a 0600 file. From the central checkout, run `meshctl register COLLECTOR_ID DEVICE_ID "Display name" --token-file /private/token-file`. Each serial connection has its own collector identity and token. The default firmware profile is `repeater-a292187`; unsupported profiles retain raw command output and report missing decoders.
4. On a Raspberry Pi, install `python3-serial` from the OS package repository. Copy the source, collector config, token file and CA certificate over a trusted channel. Copy `config/collector.json` to a private location and set the collector ID, HTTPS endpoint and serial path. Automatic selection works when exactly one stable USB by-id device is present. Run `sudo deploy/install-edge /private/collector.json /private/token-file ca.pem`. This installs and enables the system service. The Pi needs no database credentials.
5. For Grafana, use a service account with provisioning access in org 1. Generate dashboard and alert definitions with `python3 grafana/build.py` and `python3 grafana/alerts.py`. In a virtualenv with the central dependencies, run:

```sh
python grafana/provision.py --url https://grafana.example.net \
  --token-file ~/.config/mesh-telemetry/grafana.token \
  --database-file ~/.config/mesh-telemetry/grafana-database --postgres-version 1700
```

The provisioner can create a 30-day Admin service-account token from a private Grafana bootstrap credentials file using `--bootstrap-credentials`. Org Admin is used for data source creation. Dashboards and alerts keep running after the provisioning token expires. The dashboard JSON may also be imported manually after creating a PostgreSQL data source with UID `mesh-telemetry-postgres`. For file provisioning, place `grafana/meshcore-alerts.json` in Grafana's alerting provisioning directory and create the MeshCore folder. [Grafana PostgreSQL data source configuration](https://grafana.com/docs/grafana/latest/datasources/postgres/configure/)

### Upgrade and rollback

Keep the previous source and config securely. Apply additive database migrations first, ensure the writer and Grafana grants cover any added objects, then reinstall the central and edge services and rerun Grafana provisioning. The edge installer reuses its existing SQLite queue. To roll back application code, reinstall the previous compatible release and republish its dashboards. Keep the database and spool in place. Stop and disable the units to suspend collection, and preserve the SQLite state directory for later recovery. The provisioning token can be revoked in Grafana's service-account UI.

## Reliability and evidence

- The SQLite spool stores compressed raw responses with stable delivery UUIDs. It flushes in batches, normally once for short commands and once for a log. The 128 MiB pending payload budget reserves additional room for SQLite metadata. In an extended outage, the queue preserves old pending deliveries and reports dropped new captures after capacity is reached. A power failure between serial capture and SQLite commit can lose that capture. A subsequent complete firmware dump can recover packet lines retained onboard.
- the central server acknowledges only after PostgreSQL commits the receipt and raw response with synchronous commit enabled. Replaying the same UUID and content returns an acknowledgement. A UUID reused for different content is rejected. Parsing and derived writes occur in a separate transaction. Raw responses are retained for 30 days, individual packets for 180 days, statistics and hourly rollups for 730 days, and delivery receipts for 400 days by default. The collector-to-central link requires certificate-validated TLS.
- Snapshots preserve log order and repeated identical lines. Exact repeats and append-only extensions are reconciled by sequence. A suffix/prefix overlap can identify retained lines after a change, and losses remain possible when the device truncated or replaced the log, the clock regressed, or the snapshots share too little evidence. Partial responses and missing EOF are archived and do not advance the reconciliation baseline. Quiet buckets show zero only with validated log coverage. History preceding a first snapshot can contain positive observations with unknown completeness.
- The SenseCAP repeater build disables the compile-time debug packet stream. The runtime packet log appends to internal flash and each dump goes through the firmware loop byte by byte. The matching nRF52 framework allocates **28 KiB total** to the shared internal filesystem. The log's effective capacity is lower and depends on allocated files and filesystem overhead. The default warning is 12 KiB. Full-flash append failures may leave a seemingly complete EOF with old data. The 60-second poll retrieves the log without writing to the device's flash. The 2 MiB transport limit primarily protects future collectors and central ingestion. [Repeater firmware](https://github.com/meshcore-dev/MeshCore/blob/a292187/examples/simple_repeater/MyMesh.cpp), [Internal filesystem implementation](https://github.com/meshcore-dev/Adafruit_nRF52_Arduino/blob/d541301665b40959682252911e57b11df3ee651a/libraries/InternalFileSytem/src/InternalFileSystem.cpp)
- Logging is volatile across firmware reboot. The agent starts it when reconnecting and the central server can ask it to resume after detecting a reboot. A healthy collector can continue gathering firmware counters if the device's packet log is full or a storage fault delays rotation.
- Packet event times come from the firmware RTC. The `U` timestamp is UTC and Grafana displays Europe/London time. The `clock` command has one-minute precision, so skew estimates carry up to roughly 30 seconds of quantisation uncertainty. The fields `last_rssi` and `last_snr` from polled radio stats are separate from individual RX observations. Packet score is the firmware's scaled, SNR- and length-based heuristic for retransmission timing. Very large uptime and airtime counters wrap at the firmware's 32-bit millisecond boundary. Counter decreases away from that boundary are treated as resets. Windows with insufficient valid samples remain empty. RX and TX airtime percentages describe the observing radio's activity.
- Neighbour times are relative ages in the CLI reply, so the central service estimates last-heard time from collection time and keeps historical membership and SNR. The text reply can list fewer entries than the in-memory table. Reported absence refers to the most recent observed table. Packet hashes are one-byte prefixes. Possible retransmissions are local, inferred matches and do not establish successful delivery or links between other devices. The packet log contains observations and metadata without complete payloads or path bytes. [MeshCore packet format](https://docs.meshcore.io/packet_format/)
- The repeater uses its firmware config independently of the telemetry services. The polling allowlist has no LoRa transmit commands. Repeater `TX` entries include locally generated packets.

## Tests

```sh
python -m unittest discover -s tests -v
MESH_TEST_DSN='host=/private/test/socket port=55432 dbname=mesh_test' \
  python -m unittest discover -s tests -v
```

The test DSN must reference an isolated database. The integration test runs real PostgreSQL transactions and TLS HTTP delivery, deliberately uses an unavailable DB endpoint, replays committed batches, tests duplicates and genuine repeated lines, checks reset detection and checks quiet versus uncovered timeline buckets. The serial test uses pseudo-terminals to exercise disconnection and reconnection without changing the repeater clock or its LoRa configuration.

## Companion reception and public integrations

On a companion host, `meshcore-companion.service` is the sole owner of the Heltec USB serial port. The new `mesh-telemetry-companion-bridge.service` uses the owner's authenticated loopback API and sends telemetry to the central server over the same collector TLS endpoint used by Pi 3. It sends inventory, infrastructure contacts, signed advertisement bytes and reception metadata. The owner's existing bounded SQLite ring buffers events during outages. The bridge advances its durable cursor after central acknowledgement and reports ring overruns. A long enough outage can exceed that ring's capacity. The companion's message history remains on the Pi.

The central server validates the full advertisement signature before adding a node or reception to the registry. Contact snapshots supplement that registry. Automatic map submissions use verified over-the-air packets because contact snapshots lack the original signature and packet bytes. Radio metrics and routing are as reported by the receiver. A companion TX request records firmware acceptance. The USB protocol in use provides no corresponding completed TX event.

The P1-Pro firmware and its collector supply local TX and RX summaries. These logs lack the signed advertisement bytes and paths needed for the public feeds. The Heltec's existing USB Companion firmware provides those bytes and signs both integrations in hardware. The bridge and central service use the radio's existing identity.

### Review the payloads

Run on the central server, using the existing `meshctl` alias above. These commands read central storage and show unsigned requests without contacting the two services. For data that passes the current policy, the previews include the original signed advertisement bytes and fields that each destination receives. Treat the previews as private.

```sh
key=REPLACE_WITH_REPEATER_PUBLIC_KEY
meshctl integration-preview map --key "$key"
meshctl integration-preview letsmesh --key "$key"
```

The deployed config is `~/.config/mesh-telemetry/central.json` under `integrations`. [The example](config/integrations.json) starts with public checks, publishers and location sharing disabled. Populate `repeater_keys` with your own repeater public keys in the private config and set the integration region for your area. The official map check uses its public node index. LetsMesh checks use its regional packet feed. A failed or empty check does not establish absence of a third-party reception. Grafana reports the last check, its error if any, and a timestamped observation only when the external report has a full observer key distinct from local radios and a verified matching advert.

The official uploader accepts a signed JSON request containing the companion's radio preset and a `meshcore://` link carrying the original packet. The Heltec signs the SHA-256 digest of those exact JSON bytes. the central server checks the signature before posting it. The central queue rejects replays and suppresses map refreshes for adverts less than an hour newer than a successful submission. The map rejects coordinate-free advertisements, so the uploader skips them. The bridge cannot round, substitute or strip a location carried inside the signed advertisement. If that packet carries protected local coordinates, the corresponding publisher skips it. [MeshCore map documentation](https://blog.meshcore.io/2026/04/04/meshcore-map) · [Reference uploader](https://github.com/recrof/map.meshcore.io-uploader)

LetsMesh uses the EU broker `mqtt-eu-v1.letsmesh.net:443`, MQTT over verified TLS WebSockets at `/`, an on-device Ed25519-signed JWT, and the `LON` topic grouping for London. The collector publishes verified advertisements only. It publishes the receiver identity, UTC reception time, path and packet bytes, RF signal values, and the London grouping. Signed advertisements can also expose the transmitting node's advertised coordinates. Account linking, when desired, uses a LetsMesh account email file with mode `0600` and optionally the owner public key. The account email is an authentication claim. [LetsMesh onboarding](https://analyzer.letsmesh.net/observer/onboard) · [Companion packet capture](https://github.com/agessaman/meshcore-packet-capture)

### Activate after approving the preview

1. Edit `~/.config/mesh-telemetry/central.json` on the central server. Under `integrations`, set `map_enabled` to `true` for official map uploads or `letsmesh_enabled` to `true` for the EU observer. Each can be activated on its own. Keep the private config file at mode `0600`.
2. Keep `publish_repeater_location` at `false` to suppress coordinate-bearing advertisements from the configured local repeater keys. Set it to `true` only after approving the exact coordinates already carried by those signed advertisements. For the Heltec, leave `publish_observer_location` at `false` to send only the coarse region code and omit explicit observer coordinates. To send an approved explicit observer location in the status payload, set `observer_public_location` to `[latitude, longitude]` and `publish_observer_location` to `true`. LetsMesh display of those optional status fields has yet to be confirmed. Leave both location flags off until publication approval covers them.
3. For LetsMesh, review its onboarding page. If linking an account, save its approved email in a private one-line file and set `owner_email_file` to its absolute path. The reference client supports device authentication with optional account linking.
4. Re-run the preview before restarting the service. When approved, run `systemctl --user restart mesh-telemetry-central-user.service` on the central server. Open the **Radio inventory and public visibility** section of the Network Observability dashboard to check pending deliveries, successful submissions, errors and public read checks. A map submission acknowledgement and a public index entry are tracked independently. To disable either publisher, set its flag to `false` and restart the same service.

The central server keeps up to 1,000 pending items per integration. Map work expires seven days after reception and LetsMesh work expires after one day. Failures retry with exponential backoff up to one hour. Delivery summaries retain 30 days of successes. External publishing runs outside the ingestion worker and makes sign-only requests through the companion owner. A failure to publish cannot stop existing repeater telemetry or the companion's serial service.

To add another USB Companion running the same owner interface, register a separate collector with profile `usb-companion` and its own token, stable serial path and receiver key. Use [the bridge installer](deploy/install-companion-bridge) on the companion host, providing its collector config, token and central CA certificate. Use the installed service account's private paths for the cursor and local API credential. Register any owned repeater keys in `repeater_keys` so their coordinates are covered by the repeater privacy control.

## Repeater position API

The central server accepts position requests over the existing private HTTPS endpoint. Configure `repeater_control_token_file` in the central config with the absolute path to a separate bearer token file at mode `0600`. Collector credentials authenticate polling and result delivery only.

- `POST /v1/repeater-settings` with `{"collector":"collector-01"}` reads the current coordinates and advertisement policy.
- To write, include `"position":{"latitude":51.5,"longitude":-0.1}`. Use the desired position and send both coordinates together. Set `"advertise":true` inside `position` to request one local advertisement after a verified write. This requires the repeater's existing `prefs` location policy. The request does not enable Internet publishing.
- The response contains a job ID. Get the result with `GET /v1/repeater-settings/{id}` and the same administrator token. Send an optional UUID in `id` to retry a submission without creating a new job.

The USB owner performs the update and delivers the result through its durable spool. It verifies the radio's readback and attempts to restore both previous values after a partial write failure. Only a compatible collector that has checked in can receive position jobs.

The Pi 3 can run `mesh-telemetry-edge-user.service` under a user account in the `dialout` group. To migrate an installed system collector, run `deploy/install-edge-user --migrate-system` on the Pi as the user who will own the serial device. The installer uses sudo once to stop and disable the original unit, copy its private spool and token with restricted permissions, and enable the user systemd manager at boot. Later deployments use `deploy/install-edge-user` without sudo. The user unit's config is `~/.config/mesh-telemetry/edge/collector.json` and its spool is `~/.local/state/mesh-telemetry-edge/spool.sqlite3`.
