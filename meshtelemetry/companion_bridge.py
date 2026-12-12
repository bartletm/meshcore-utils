"""Forward selected events from the existing Pi 5 USB owner's loopback API."""

import argparse
import json
import logging
import os
import signal
import socket
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from .air import INFRASTRUCTURE, ROLES, radio_params
from .edge import Client, NoRedirect, mark, record
from .protocol import encode, event, now, timestamp


class LocalAPI:
    def __init__(self, port, token):
        self.url = f"http://127.0.0.1:{int(port)}"
        self.headers = {"Authorization": "Bearer " + token}
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def request(self, path, body=None):
        request = urllib.request.Request(self.url + path, body, self.headers)
        if body is not None:
            request.add_header("Content-Type", "application/json")
        with self.opener.open(request, timeout=15) as response:
            data = response.read(2 * 1024 * 1024 + 1)
        if len(data) > 2 * 1024 * 1024:
            raise ValueError("companion response too large")
        return json.loads(data)


class Bridge:
    def __init__(self, local, central, cursor, receiver, params):
        self.local = local
        self.central = central
        self.cursor = cursor
        self.receiver = receiver
        self.params = radio_params(params)
        self.identity = {}
        self.state = {"after": 0, "buffer_gaps": 0, "last_rx": None, "last_tx_request": None}
        if cursor.exists():
            self.state.update(json.loads(cursor.read_text()))

    def save(self, state):
        pending = self.cursor.with_suffix(".tmp")
        with pending.open("wb") as file:
            file.write(encode(state))
            file.flush()
            os.fsync(file.fileno())
        pending.replace(self.cursor)
        directory = os.open(self.cursor.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        self.state = state

    def inventory(self):
        connected = False
        try:
            health = self.local.request("/v1/health")
            if health["connected"]:
                device = self.local.request("/v1/device")
                radio = self.local.request("/v1/radio")
                key = radio["public_key"].lower()
                if key != self.receiver:
                    self.identity = {}
                    raise ValueError("companion identity differs from registered receiver")
                params = radio_params({key: radio["radio_" + key] for key in ("freq", "bw", "sf", "cr")})
                self.identity = {
                    "model": device.get("model"), "name": radio.get("name"), "key": key, "radio": params,
                    "firmware": " ".join(str(device[k]) for k in ("ver", "fw_build") if k in device),
                }
                connected = True
        except OSError:
            pass
        value = {**self.identity, "host": socket.gethostname(), "connected": connected,
                 **{key: self.state[key] for key in ("buffer_gaps", "last_rx", "last_tx_request")}}
        self.central.upload([encode(record("companion-state", encode(value), "complete", mark()))])

    def send_events(self):
        current = self.state.copy()
        result = self.local.request(f"/v1/events?after={current['after']}&limit=50")
        oldest, newest = result["oldest_id"], result["newest_id"]
        if newest is not None and newest < current["after"]:
            current["after"] = 0
            current["buffer_gaps"] += 1
            self.save(current)
            return
        if oldest is not None and oldest > current["after"] + 1:
            current["buffer_gaps"] += oldest - current["after"] - 1
        outgoing = []
        for item in result["events"]:
            received = timestamp(item["received_at"]).isoformat()
            current["after"] = item["id"]
            if item["type"] == "tx_request_accepted":
                current["last_tx_request"] = max(current["last_tx_request"] or received, received)
            if item["type"] != "rx_log_data":
                continue
            current["last_rx"] = max(current["last_rx"] or received, received)
            payload = item["data"]["payload"]
            if payload.get("payload_type") != 4 or not isinstance(payload.get("payload"), str):
                continue
            # The SDK raw_hex includes the SNR and RSSI prefix. payload is the RF frame.
            capture = {"raw": payload["payload"], "rssi": payload.get("rssi"), "snr": payload.get("snr"),
                       "receiver": self.receiver, "radio": item["data"].get("capture_radio", self.params)}
            delivery = str(uuid.uuid5(uuid.NAMESPACE_URL, f"meshcore:advert:{self.receiver}:{item['id']}:{received}"))
            outgoing.append(encode({
                **record("companion-advert", encode(capture), "complete", (time.monotonic(), received), delivery),
                "collected_at": received, "duration_ms": 0,
            }))
        if outgoing:
            self.central.upload(outgoing)
        if current != self.state:
            self.save(current)

    def contacts(self):
        if not self.identity:
            return
        outgoing = []
        for key, contact in self.local.request("/v1/contacts").items():
            if ROLES.get(contact.get("type")) in INFRASTRUCTURE:
                data = {"key": key, "name": contact.get("adv_name"), "type": contact["type"],
                        "last_advert": contact.get("last_advert")}
                outgoing.append(encode(record("companion-contact", encode(data), "complete", mark())))
        for offset in range(0, len(outgoing), 50):
            self.central.upload(outgoing[offset:offset + 50])

    def sign(self):
        job = self.central.request("/v1/companion/sign")["signature_job"]
        if job:
            signature = self.local.request("/v1/integration-sign", encode({
                "purpose": job["purpose"], "data": job["data"], "key": self.receiver,
            }))["signature"]
            self.central.request("/v1/companion/sign", encode({"id": job["id"], "signature": signature}))


def run(bridge, stop):
    inventory_due = contacts_due = 0
    backoff = 1
    while not stop.is_set():
        try:
            current = time.monotonic()
            if current >= inventory_due:
                bridge.inventory()
                inventory_due = current + 30
            bridge.send_events()
            try:
                bridge.sign()
            except (OSError, KeyError, ValueError) as error:
                event("signing_unavailable", logging.WARNING, kind=type(error).__name__,
                      http_status=getattr(error, "code", None))
            if current >= contacts_due:
                contacts_due = current + 300
                try:
                    bridge.contacts()
                except (OSError, KeyError, ValueError) as error:
                    event("contacts_unavailable", logging.WARNING, kind=type(error).__name__)
            backoff = 1
            stop.wait(2)
        except (OSError, ValueError, KeyError, TypeError) as error:
            event("companion_bridge_retry", logging.WARNING, kind=type(error).__name__,
                  http_status=getattr(error, "code", None), retry_seconds=backoff)
            stop.wait(backoff)
            backoff = min(60, backoff * 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    os.umask(0o077)
    cfg = json.loads(args.config.read_text())
    local = LocalAPI(cfg["local_port"], Path(cfg["local_token_file"]).read_text().strip())
    central = Client(cfg["central_url"], cfg["collector_id"], Path(cfg["central_token_file"]).read_text().strip(),
                     cfg["ca_file"])
    bridge = Bridge(local, central, Path(cfg["cursor_file"]), cfg["receiver_key"], cfg["radio"])
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    run(bridge, stop)


if __name__ == "__main__":
    main()
