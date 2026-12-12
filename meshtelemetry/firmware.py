"""Central decoder for the MeshCore repeater CLI at revision a292187."""

import hashlib
import json
import math
import re
from datetime import UTC, datetime, timedelta

PARSER = "repeater-a292187/1"
TYPES = {
    0: "Request", 1: "Response", 2: "Individual text", 3: "Acknowledgement",
    4: "Advertisement", 5: "Group text", 6: "Group data", 7: "Anonymous request",
    8: "Path response", 9: "Route trace", 10: "Multipart", 11: "Control / discovery", 15: "Raw custom",
}
ERRORS = {
    0: "Event queue full", 1: "CAD timeout", 2: "Start RX timeout",
    8: "Invalid UTF-8 or padding in admin text",
}
STATS_FIELDS = {
    "stats-core": ("battery_mv", "uptime_secs", "errors", "queue_len"),
    "stats-radio": ("noise_floor", "last_rssi", "last_snr", "tx_air_secs", "rx_air_secs"),
    "stats-packets": ("recv", "sent", "flood_tx", "direct_tx", "flood_rx", "direct_rx", "recv_errors"),
}
COUNTERS = {
    "stats-radio": ("tx_air_secs", "rx_air_secs"),
    "stats-packets": STATS_FIELDS["stats-packets"],
}
AIR_WRAP = 2**32 / 1000
UPTIME_WRAP = AIR_WRAP
PACKET = re.compile(
    r"(?P<clock>\d\d:\d\d:\d\d - \d{1,2}/\d{1,2}/\d{4}) U: "
    r"(?P<direction>RX|TX|TX FAIL!), len=(?P<length>\d+) \(type=(?P<type>\d+), "
    r"route=(?P<route>[^,\s]+), payload_len=(?P<payload>\d+)\)(?P<extra>.*)\Z"
)
EXTRA = re.compile(
    r"\s*(?:SNR=(?P<snr>[+-]?\d+(?:\.\d+)?)\s*)?"
    r"(?:RSSI=(?P<rssi>[+-]?\d+(?:\.\d+)?)\s*)?"
    r"(?:score=(?P<score>[+-]?\d+)\s*)?"
    r"(?:\[(?P<src>[0-9a-fA-F]{2}) -> (?P<dst>[0-9a-fA-F]{2})\])?\s*\Z"
)
NEIGHBOR = re.compile(r"([0-9A-Fa-f]{8}):(\d+):(-?\d+)\Z")


def frame(raw, command):
    lines = raw.decode("utf-8", errors="replace").splitlines()
    for index, line in enumerate(lines):
        if line.strip() == command:
            return lines[index + 1:]
    raise ValueError("missing command echo")


def response(raw, command):
    lines = frame(raw, command)
    for index, line in enumerate(lines):
        clean = line.lstrip()
        if clean.startswith("->"):
            return [clean[2:].strip(), *(line.strip() for line in lines[index + 1:] if line.strip())]
    raise ValueError("missing CLI reply")


def number(value):
    return type(value) in (int, float) and abs(value) <= 2**53 and math.isfinite(value)


def stats(command, raw):
    value = json.loads(response(raw, command)[0])
    if not isinstance(value, dict) or any(not number(value.get(key)) for key in STATS_FIELDS[command]):
        raise ValueError("missing or invalid statistics fields")
    def uint(field, limit=2**32):
        return type(value[field]) is int and 0 <= value[field] < limit
    unsigned = STATS_FIELDS[command] if command != "stats-radio" else COUNTERS[command]
    if any(not uint(field) for field in unsigned):
        raise ValueError("unexpected counter type or range")
    if command == "stats-core" and not uint("errors", 2**16):
        raise ValueError("invalid error mask")
    if any(not number(item) for item in value.values()):
        raise ValueError("unexpected statistics value")
    return value


def counter_deltas(command, previous, current, elapsed):
    # Counts from a reset-crossing interval are unknowable. A wrap is
    # recognised only near the firmware modulus and with a plausible delta.
    result = {}
    events = {}
    for key in COUNTERS[command]:
        old, new = previous[key], current[key]
        radio = command == "stats-radio"
        modulus = AIR_WRAP if radio else 2**32
        plausible = elapsed + 2 if radio else elapsed * 200 + 2
        if new >= old:
            if new - old > plausible:
                events[key] = "implausible"
            else:
                result[key] = new - old
        elif modulus - old + new <= plausible and old >= modulus * 0.99:
            result[key] = round(modulus - old + new) if radio else modulus - old + new
            events[key] = "wrap"
        else:
            events[key] = "reset"
    if "reset" in events.values() or "implausible" in events.values():
        result.clear()
    return result, events


def packet(line):
    match = PACKET.fullmatch(line)
    if not match:
        raise ValueError("unrecognised packet record")
    extra = EXTRA.fullmatch(match["extra"])
    if not extra:
        raise ValueError("unrecognised packet fields")
    timestamp = datetime.strptime(match["clock"], "%H:%M:%S - %d/%m/%Y").replace(tzinfo=UTC)
    type_id, length, payload = map(int, (match["type"], match["length"], match["payload"]))
    if not 0 <= type_id < 32768 or not 0 <= payload <= length < 32768 or len(match["route"]) > 16:
        raise ValueError("out of range packet fields")
    direction = "TX_FAIL" if match["direction"] == "TX FAIL!" else match["direction"]
    return (
        timestamp, direction, length, payload, type_id, TYPES.get(type_id, f"Unknown ({type_id})"),
        {"F": "Flood", "D": "Direct"}.get(match["route"], match["route"]),
        float(extra["rssi"]) if extra["rssi"] is not None else None,
        float(extra["snr"]) if extra["snr"] is not None else None,
        int(extra["score"]) if extra["score"] is not None else None,
        extra["src"].upper() if extra["src"] else None, extra["dst"].upper() if extra["dst"] else None,
    )


def log_lines(raw):
    lines = frame(raw, "log")
    if not lines or not re.fullmatch(r"\s*->\s*EOF\s*", lines[-1]):
        raise ValueError("missing log EOF")
    return [line for line in lines[:-1] if line.strip()]


def fingerprints(lines):
    return b"".join(hashlib.blake2b(line.encode(), digest_size=16).digest() for line in lines)


def overlap(previous, current):
    """Return the already observed prefix length and transition type.

    Before any overlap search, prefer exact append and strict-prefix checks.
    Rolling logs match the longest suffix of the previous snapshot in linear
    time, retaining repeated occurrences within each snapshot.
    """
    if not previous:
        return 0, "initial"
    if not current:
        return 0, "empty"
    if current.startswith(previous):
        return len(previous) // 16, "continuous"
    if previous.startswith(current):
        return len(current) // 16, "truncated"
    old = memoryview(previous)
    new = memoryview(current)
    n = len(current) // 16
    failure = [0] * n
    k = 0

    def at(data, index):
        return data[index * 16:index * 16 + 16]

    for i in range(1, n):
        while k and at(new, k) != at(new, i):
            k = failure[k - 1]
        if at(new, k) == at(new, i):
            k += 1
        failure[i] = k
    k = 0
    tail_start = max(0, len(previous) // 16 - n)
    for i in range(tail_start, len(previous) // 16):
        while k and (k == n or at(new, k) != at(old, i)):
            k = failure[k - 1]
        if at(new, k) == at(old, i):
            k += 1
    return k, "rolled" if k else "discontinuous"


def neighbors(raw, collected):
    lines = response(raw, "neighbors")
    if lines == ["-none-"]:
        return []
    result, seen = [], set()
    for line in lines:
        match = NEIGHBOR.fullmatch(line)
        if not match:
            raise ValueError("invalid neighbour entry")
        prefix, age, snr = match.groups()
        prefix, age, snr = prefix.upper(), int(age), int(snr)
        if prefix in seen or age > 2**31 - 1 or not -128 <= snr <= 127:
            raise ValueError("invalid neighbour age, SNR or duplicated prefix")
        seen.add(prefix)
        result.append((prefix, age, collected - timedelta(seconds=age), snr / 4))
    return result
