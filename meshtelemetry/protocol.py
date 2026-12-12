"""Shared command identifiers and wire limits."""

import json
import logging
import re
from datetime import UTC, datetime

STATS = ("stats-core", "stats-radio", "stats-packets")
INVENTORY = (
    "ver", "board", "get name", "get public.key", "get radio", "get tx",
    "get advert.interval", "get flood.advert.interval", "get dutycycle",
)
READ_ONLY = (*STATS, *INVENTORY, "neighbors", "clock", "log")
COMMANDS = (*READ_ONLY, "log start", "health")
LOG_ROTATION = "log-rotation"
MAX_CAPTURE = 2 * 1024 * 1024
MAX_BATCH = 8 * 1024 * 1024
MAX_RECORDS = 64
ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
INTERVALS = {
    "stats": (30, 10, 3600),
    "log": (60, 30, 3600),
    "neighbors": (300, 60, 86400),
    "clock": (300, 60, 86400),
    "inventory": (3600, 300, 86400),
    "health": (30, 15, 300),
}


def now():
    return datetime.now(UTC)


def timestamp(value):
    date = datetime.fromisoformat(value)
    if date.utcoffset() is None:
        raise ValueError("timestamp needs a UTC offset")
    return date.astimezone(UTC)


def intervals(config):
    result = {}
    for key, (default, low, high) in INTERVALS.items():
        value = config.get(key, default)
        if type(value) is not int or not low <= value <= high:
            raise ValueError(f"invalid {key} interval")
        result[key] = value
    return result


def encode(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def event(name, level=logging.INFO, **fields):
    logging.log(level, "%s", encode({"event": name, **fields}).decode())
