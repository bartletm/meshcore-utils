"""MeshCore over-the-air advertisement fields and publishing wire formats."""

import base64
import hashlib
import json
import re
from dataclasses import dataclass

MAP_URL = "https://map.meshcore.io/api/v1/uploader/node"
MAP_NODE = "https://map.meshcore.io/?public_key="
BROKER = "mqtt-eu-v1.letsmesh.net"
KEY = re.compile(r"[0-9a-fA-F]{64}\Z")
ROLES = {1: "companion", 2: "repeater", 3: "room", 4: "sensor"}
INFRASTRUCTURE = {"repeater", "room", "sensor"}
ROUTES = ("transport_flood", "flood", "direct", "transport_direct")


@dataclass(frozen=True)
class Advert:
    raw: bytes
    payload: bytes
    key: str
    timestamp: int
    role: str | None
    name: str | None
    lat: float | None
    lon: float | None
    route: str
    hops: int
    hash_width: int
    path: str

    @property
    def relayed(self):
        # Flood paths record traversed relays. Direct paths record remaining
        # routing information and do not establish the prior hop count.
        if self.route in {"flood", "transport_flood"}:
            return self.hops > 0
        if self.route == "direct" and self.hops == 0:
            return False
        return None

    @property
    def hash(self):
        return hashlib.sha256(b"\x04" + self.payload).hexdigest()[:16].upper()


def parse_advert(raw):
    if not 103 <= len(raw) <= 255 or (raw[0] >> 2) & 15 != 4:
        raise ValueError("invalid advertisement packet")
    route = raw[0] & 3
    offset = 5 if route in (0, 3) else 1
    hops = raw[offset] & 63
    width = (raw[offset] >> 6) + 1
    start = offset + 1 + hops * width
    payload = raw[start:]
    if width > 3 or not 101 <= len(payload) <= 132:
        raise ValueError("invalid advertisement path or payload size")
    flags = payload[100]
    index = 101
    lat = lon = None
    if flags & 16:
        if len(payload) < index + 8:
            raise ValueError("truncated advertised location")
        lat = int.from_bytes(payload[index:index + 4], "little", signed=True) / 1_000_000
        lon = int.from_bytes(payload[index + 4:index + 8], "little", signed=True) / 1_000_000
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError("invalid advertised location")
        index += 8
    index += 2 * ((bool(flags & 32)) + (bool(flags & 64)))
    if len(payload) < index:
        raise ValueError("truncated advertisement features")
    name = payload[index:].decode("utf-8", errors="replace").strip("\0") if flags & 128 else None
    return Advert(raw, payload, payload[:32].hex(), int.from_bytes(payload[32:36], "little"),
                  ROLES.get(flags & 15), name, lat, lon, ROUTES[route], hops, width,
                  raw[offset + 1:start].hex())


def verify_signature(key, signature, message):
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    try:
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(key)).verify(signature, message)
    except (ValueError, InvalidSignature):
        return False
    return True


def verified(advert):
    return verify_signature(advert.key, advert.payload[36:100],
                            advert.payload[:36] + advert.payload[100:])


def radio_params(params):
    if (not isinstance(params, dict) or set(params) != {"freq", "bw", "sf", "cr"}
            or not all(type(params[k]) in (float, int) and low <= params[k] <= high
                       for k, low, high in (("freq", 100, 1000), ("bw", 1, 500),
                                             ("sf", 5, 12), ("cr", 5, 8)))
            or not all(type(params[k]) is int for k in ("sf", "cr"))):
        raise ValueError("invalid radio parameters")
    return params


def compact(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def map_data(params, advert):
    return compact({"params": radio_params(params), "links": ["meshcore://" + advert.raw.hex()]}).decode()


def b64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def jwt_input(key, issued, email=None, owner=None):
    claims = {"publicKey": key.upper(), "iat": issued, "exp": issued + 3600, "aud": BROKER}
    if owner:
        claims["owner"] = owner.upper()
    if email:
        claims["email"] = email
    return ".".join((b64url(compact({"alg": "Ed25519", "typ": "JWT"})), b64url(compact(claims))))


def signing_message(kind, data, key, clock):
    if not isinstance(data, str) or not 1 <= len(data) <= 2048:
        raise ValueError("invalid signing data")
    if kind == "map":
        obj = json.loads(data)
        if not isinstance(obj, dict) or set(obj) != {"params", "links"}:
            raise ValueError("invalid map fields")
        radio_params(obj["params"])
        links = obj["links"]
        if (not isinstance(links, list) or len(links) != 1 or not isinstance(links[0], str)
                or not re.fullmatch(r"meshcore://[a-fA-F0-9]{206,510}", links[0])):
            raise ValueError("invalid map link")
        if parse_advert(bytes.fromhex(links[0][11:])).role not in INFRASTRUCTURE:
            raise ValueError("map requires infrastructure")
        return hashlib.sha256(data.encode()).digest()
    if kind == "letsmesh":
        header, separator, encoded = data.partition(".")
        if not separator or not re.fullmatch(r"[A-Za-z0-9_-]+", encoded):
            raise ValueError("invalid observer token")
        claims = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
        if not isinstance(claims, dict):
            raise ValueError("invalid observer claims")
        issued = claims.get("iat")
        owner, email = claims.get("owner"), claims.get("email")
        if (type(issued) is not int or abs(clock - issued) > 180
                or (owner is not None and (not isinstance(owner, str) or not KEY.fullmatch(owner)))
                or (email is not None and (not isinstance(email, str) or not 1 <= len(email) <= 254))
                or data != jwt_input(key, issued, email, owner)):
            raise ValueError("invalid observer claims")
        return data.encode("ascii")
    raise ValueError("invalid signing purpose")


def observer_packet(advert, row):
    received = row["received_at"]
    return {
        "origin": row["receiver_name"], "origin_id": row["receiver_key"].upper(),
        "timestamp": received.isoformat(), "type": "PACKET", "direction": "rx",
        "time": received.strftime("%H:%M:%S"), "date": received.strftime("%d/%m/%Y"),
        "len": str(len(advert.raw)), "packet_type": "4", "route": ("F", "F", "D", "T")[advert.raw[0] & 3],
        "payload_len": str(len(advert.payload)), "raw": advert.raw.hex().upper(),
        "SNR": str(row["snr"]) if row["snr"] is not None else "",
        "RSSI": str(row["rssi"]) if row["rssi"] is not None else "", "hash": advert.hash,
    }
