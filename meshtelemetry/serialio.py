"""Single-owner framing for the repeater's echoed, CR-terminated USB CLI."""

import glob
import re
import time
from dataclasses import dataclass

from .protocol import COMMANDS, MAX_CAPTURE, STATS

REPLY = re.compile(rb"^\s*->\s*(.*)$")
POSITION_WRITE = re.compile(r"set (?:lat|lon) -?\d{1,3}\.\d{6}\Z")
EOF_REPLY = re.compile(rb"^\s*->\s*EOF\s*$")
REJECTED = (b"unknown command", b"unknown config", b"error", b"err:", b"(err:", b"??:")


@dataclass
class Capture:
    raw: bytes
    status: str


class Repeater:
    def __init__(self, device="auto", baud=115200, log_timeout=60):
        self.device = device
        self.baud = baud
        self.log_timeout = log_timeout
        self.port = None
        self.pending = bytearray()
        self.ready_at = 0
        self.failures = 0

    def path(self):
        if self.device != "auto":
            return self.device
        paths = glob.glob("/dev/serial/by-id/*")
        if len(paths) != 1:
            raise OSError("automatic serial selection requires exactly one by-id device")
        return paths[0]

    def open(self):
        import serial
        import fcntl
        import termios

        port = serial.Serial(
            port=None, baudrate=self.baud, bytesize=8, parity="N", stopbits=1,
            timeout=0.10, write_timeout=2, xonxoff=False, rtscts=False,
            dsrdtr=False, exclusive=True,
        )
        # TinyUSB CDC needs DTR for host presence. Avoid toggling it or using
        # the bootloader's 1200-baud touch sequence.
        port.dtr = True
        port.rts = False
        port.port = self.path()
        try:
            port.open()
            fcntl.ioctl(port.fileno(), termios.TIOCEXCL)
        except (OSError, ValueError):
            port.close()
            raise
        self.port = port
        self.pending.clear()
        time.sleep(0.20)

    def close(self):
        if self.port is not None:
            try:
                self.port.close()
            finally:
                self.port = None
                self.pending.clear()

    def command(self, command):
        if command not in COMMANDS or command == "health":
            raise ValueError("command not supported")
        return self._exchange(command)

    def settings_command(self, command):
        if command not in {"get lat", "get lon", "gps advert", "advert.zerohop"} and not POSITION_WRITE.fullmatch(command):
            raise ValueError("repeater settings command not supported")
        return self._exchange(command)

    def discover(self):
        return self._exchange("discover.neighbors")

    def erase_archived_log(self):
        """Erase through the local collector after durable snapshotting."""
        capture = self._exchange("log erase")
        return capture.status == "complete" and any(
            re.fullmatch(rb"\s*->\s*log erased\s*", line) for line in capture.raw.splitlines()
        )

    def _exchange(self, command):
        if time.monotonic() < self.ready_at:
            return Capture(b"", "serial_backoff")
        captured = bytearray()
        try:
            if self.port is None:
                self.open()
            # The matching echo is the start boundary. Preserve any leading bytes
            # for forensic inspection, but never accept their reply terminator.
            wire = command.encode()
            if self.port.write(wire + b"\r") != len(wire) + 1:
                raise OSError("short serial write")
            timeout = self.log_timeout if command == "log" else 4
            status = self._read(wire, timeout, captured)
        except OSError:
            captured.extend(self.pending[:MAX_CAPTURE - len(captured)])
            status = "serial_error"
        if status in {"timeout", "serial_error", "oversize"}:
            self.close()
            self.failures += 1
            self.ready_at = time.monotonic() + min(60, 2 ** min(6, self.failures))
        else:
            self.failures = 0
        return Capture(bytes(captured), status)

    def _read(self, wire, timeout, captured):
        deadline = time.monotonic() + timeout
        echo = False
        reply = None
        last_read = time.monotonic()
        # Neighbours are the only configured multiline non-log response. Its
        # firmware has no end marker; use a short idle boundary after the prompt.
        while time.monotonic() < deadline:
            chunk = self.port.read(min(8192, self.port.in_waiting or 1))
            if not chunk:
                if reply is not None and wire == b"neighbors" and time.monotonic() - last_read >= 0.25:
                    if self.pending:
                        captured.extend(self.pending)
                        return "timeout"
                    return "complete"
                continue
            last_read = time.monotonic()
            self.pending.extend(chunk)
            if len(captured) + len(self.pending) > MAX_CAPTURE:
                captured.extend(self.pending[:MAX_CAPTURE - len(captured)])
                return "oversize"
            end = self.pending.find(b"\n")
            consumed = 0
            while end >= 0:
                line = bytes(self.pending[consumed:end + 1])
                consumed = end + 1
                captured.extend(line)
                clean = line.strip()
                if not echo:
                    echo = clean == wire
                elif wire == b"log" and EOF_REPLY.fullmatch(line):
                    del self.pending[:consumed]
                    return "complete"
                elif reply is None and (match := REPLY.fullmatch(clean)):
                    reply = match[1].strip()
                    if reply.lower().startswith(REJECTED):
                        del self.pending[:consumed]
                        return "rejected"
                    if wire not in (b"log", b"neighbors"):
                        del self.pending[:consumed]
                        if wire.decode() in STATS and not (reply.startswith(b"{") and reply.endswith(b"}")):
                            return "malformed"
                        return "complete" if reply else "malformed"
                end = self.pending.find(b"\n", consumed)
            del self.pending[:consumed]
        captured.extend(self.pending)
        return "timeout"
