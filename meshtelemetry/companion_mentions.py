"""Reply to channel mentions and echo DMs from one configured contact."""

import asyncio
from collections import deque
import hashlib
import hmac
import json
import logging
import re
from zoneinfo import ZoneInfo


LOG = logging.getLogger(__name__)
MAX_CHANNEL_TEXT_BYTES = 160  # Includes the sender name and ": " added by the firmware.
MAX_DIRECT_TEXT_BYTES = 140


class MentionReplies:
    def __init__(self, settings):
        self.node = settings["node"]
        self.sender = settings["sender"].casefold()
        self.channel = settings["channel"]
        self.slot = settings["slot"]
        self.fingerprint = bytes.fromhex(settings["key_sha256"])
        self.timezone = ZoneInfo(settings["timezone"])
        self.direct_public_key = settings.get("direct_public_key")
        if self.direct_public_key is not None:
            if not isinstance(self.direct_public_key, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", self.direct_public_key):
                raise ValueError("DM echoes require a full 64-character contact public key")
            self.direct_public_key = self.direct_public_key.lower()
        if not all(isinstance(value, str) and value.strip() for value in (self.node, self.sender, self.channel)):
            raise ValueError("Mention replies require a node, sender, and channel name")
        if type(self.slot) is not int or not 1 <= self.slot <= 254 or len(self.fingerprint) != 32:
            raise ValueError("Mention replies require a non-Public slot and a SHA-256 key fingerprint")
        node = re.escape(self.node)
        self.mention = re.compile(rf"(?<![\w@])@(?:\[{node}\]|{node}(?![\w-]))", re.IGNORECASE)
        self.recent = deque(maxlen=128)
        self.pending = asyncio.Queue(maxsize=32)

    @classmethod
    def from_file(cls, path):
        try:
            settings = json.loads(path.read_text())
        except FileNotFoundError:
            return None
        return cls(settings)

    def matches_channel(self, node, channel):
        secret = channel.get("channel_secret")
        return (
            node == self.node
            and channel.get("channel_name") == self.channel
            and isinstance(secret, bytes)
            and len(secret) == 16
            and hmac.compare_digest(hashlib.sha256(secret).digest(), self.fingerprint)
        )

    def record(self, message, received_at):
        if message.get("channel_idx") != self.slot or message.get("txt_type") != 0:
            return
        text = message.get("text")
        if not isinstance(text, str):
            return
        sender, _, body = text.partition(": ")
        if sender.casefold() != self.sender or not self.mention.search(body):
            return
        text_limit = MAX_CHANNEL_TEXT_BYTES - len(f"{self.node}: ".encode("utf-8"))
        self.queue_reply(self.slot, message, body, received_at, text_limit)

    def record_direct(self, message, received_at):
        if self.direct_public_key is None or message.get("txt_type") != 0:
            return
        if message.get("pubkey_prefix") != self.direct_public_key[:12]:
            return
        body = message.get("text")
        if isinstance(body, str):
            self.queue_reply(self.direct_public_key, message, body, received_at, MAX_DIRECT_TEXT_BYTES)

    def queue_reply(self, recipient, message, body, received_at, text_limit):
        timestamp = message.get("sender_timestamp")
        identity = (recipient, timestamp, message["text"])
        if type(timestamp) is int and identity in self.recent:
            return
        local = received_at.astimezone(self.timezone)
        header = f"Received at {local:%Y-%m-%d %H:%M:%S}\n"
        quote_budget = text_limit - len(f"{header}“”".encode("utf-8"))
        encoded = body.encode("utf-8")
        if len(encoded) > quote_budget:
            ellipsis = "…"
            prefix = encoded[:quote_budget - len(ellipsis.encode("utf-8"))]
            body = prefix.decode("utf-8", errors="ignore") + ellipsis
        try:
            self.pending.put_nowait((recipient, f"{header}“{body}”"))
        except asyncio.QueueFull:
            LOG.warning("Automatic reply queue is full")
            return
        if type(timestamp) is int:
            self.recent.append(identity)

    async def run(self, send):
        while True:
            recipient, text = await self.pending.get()
            await send(recipient, text)
