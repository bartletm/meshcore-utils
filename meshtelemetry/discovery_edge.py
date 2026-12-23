"""One-shot, fail-closed USB discovery within the existing serial owner."""

import base64
import math
import time
from pathlib import Path

from . import firmware as fw
from .protocol import now, timestamp

BUILDS = {("Heltec V4.3 OLED", "v1.19.0-a292187"), ("Seeed SenseCap Solar", "dev-0e18fc8")}


def airtime_ms(length, radio):
    _, bandwidth, sf, cr = radio.split(",")
    bandwidth, sf, cr = float(bandwidth), int(sf), int(cr)
    if not 7 <= sf <= 12 or not 7 <= bandwidth <= 500 or not 5 <= cr <= 8:
        raise ValueError("unsupported LoRa settings")
    symbol = 2**sf / bandwidth
    de = int(symbol >= 16)
    blocks = math.ceil((8*length-4*sf+28+16)/(4*(sf-2*de)))
    return (32 if sf<=8 else 16)*symbol + (4.25+8+max(0,blocks)*cr)*symbol


def check_budget(grant, core, stats, duty, cost, stamp):
    elapsed = (stamp-timestamp(grant["sample_at"])).total_seconds()
    if not 0<=elapsed<=95 or abs(stamp.timestamp()-core["uptime_secs"]-grant["boot"])>4:
        raise ValueError("stale data or changed boot")
    if not 0<=stats["tx_air_secs"]-grant["tx_latest"]<=elapsed+2:
        raise ValueError("counter discontinuity")
    used = stats["tx_air_secs"]-grant["tx_start"]
    if not 0<duty<=100 or used<0:
        raise ValueError("invalid duty data")
    # Whole-second counter truncation and the final USB read both need headroom.
    if used+2+cost/1000 > 36*min(8,duty):
        raise ValueError("rolling TX limit or insufficient headroom")
    if core["queue_len"]>1:
        raise ValueError("busy transmit queue")


class Discovery:
    def __init__(self, radio, capture, spool, emit, synchronized, collector):
        self.radio = radio
        self.capture = capture
        self.spool = spool
        self.emit = emit
        self.synchronized = synchronized
        self.collector = collector
        self.active = None

    def read(self, command):
        item = self.capture(command)
        self.spool.put([(item,None)])
        if item["status"] != "complete":
            raise ValueError("failed "+command)
        return base64.b64decode(item["raw_b64"]), timestamp(item["collected_at"])

    def inventory(self, command):
        raw, _ = self.read(command)
        return fw.response(raw,command)[0].removeprefix("> ").strip()

    def start(self, grant):
        info = {"id":grant["id"], "phase":"begin"}
        try:
            if (self.collector != grant["collector"] or not self.radio.device.startswith("/dev/serial/by-id/")
                    or not Path(self.radio.device).exists() or not self.synchronized()):
                raise ValueError("USB identity or time unavailable")
            if self.spool.pending_rotation() or self.spool.status()["spool_bytes"]+262144>self.spool.limit:
                raise ValueError("collector storage busy")
            board, version = self.inventory("board"), self.inventory("ver")
            if (board,version.split()[0]) not in BUILDS:
                raise ValueError("unverified build")
            radio = self.inventory("get radio")
            info["radio"] = {"board":board,"version":version,"preset":radio,"tx":self.inventory("get tx"),
                             "key":self.inventory("get public.key")}
            duty = self.inventory("get dutycycle")
            if not duty.endswith("%"):
                raise ValueError("missing duty limit")
            info.update(duty=float(duty[:-1]),ms=airtime_ms(12,radio))
            self.read("log")
            core = fw.stats("stats-core",self.read("stats-core")[0])
            stats_raw, budget_at = self.read("stats-radio")
            stats = fw.stats("stats-radio",stats_raw)
            info.update(noise=stats["noise_floor"],tx=stats["tx_air_secs"]-grant["tx_start"])
            check_budget(grant,core,stats,info["duty"],info["ms"],now())
            raw, baseline = self.read("neighbors")
            fw.neighbors(raw,baseline)
            self.truncated = len("\n".join(fw.response(raw, "neighbors"))) >= 134
            info["baseline"] = baseline.isoformat()
            stamp = now()
            if (not 0 <= (stamp-budget_at).total_seconds() <= 1
                    or not 0 <= (stamp-timestamp(grant["issued"])).total_seconds() <= 20
                    or not self.radio.port or not Path(self.radio.device).exists()):
                raise ValueError("expired grant or detached USB")
            started = time.monotonic()
            self.active = (grant["id"],started,core["uptime_secs"],self.radio.port)
            self.next_scan = started+2
            self.first_log = True
            info["requested"] = stamp.isoformat()
            reply = self.radio.discover()
            info["reply"] = reply.raw.decode(errors="replace")
            if reply.status != "complete" or fw.response(reply.raw,"discover.neighbors") != ["OK - Discover sent"]:
                raise ValueError("CLI acknowledgement unavailable")
        except (ValueError, IndexError, KeyError, OSError) as error:
            info["reason"] = str(error)[:120]
        self.emit(info)

    def poll(self):
        if not self.active or time.monotonic()<self.next_scan:
            return
        cycle,started,uptime,port = self.active
        elapsed = time.monotonic()-started
        scan = self.capture("neighbors")
        self.spool.put([(scan, None)])
        if scan["status"] == "complete":
            try:
                lines = fw.response(base64.b64decode(scan["raw_b64"]), "neighbors")
                self.truncated |= len("\n".join(lines)) >= 134
            except ValueError:
                self.truncated = True
        if self.first_log or elapsed>=60:
            self.spool.put([(self.capture("log"),None)])
            self.first_log = False
        if elapsed<60:
            self.next_scan = min(started+60,time.monotonic()+5)
            return
        self.active = None
        try:
            core = fw.stats("stats-core",self.read("stats-core")[0])
            continuous = self.radio.port is port and abs(core["uptime_secs"]-uptime-elapsed)<4
        except (ValueError, IndexError):
            continuous = False
        self.emit({"id":cycle, "phase":"end", "continuous":continuous, "truncated":self.truncated})
