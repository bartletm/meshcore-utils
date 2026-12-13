import asyncio
from datetime import UTC, datetime
import hashlib
import unittest
from unittest.mock import AsyncMock

from meshtelemetry.companion_mentions import MentionReplies


TEST_KEY = bytes(range(16))


class MentionReplyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.replies = MentionReplies({
            "node": "Home Radio", "sender": "Mobile Radio", "channel": "Private", "slot": 1,
            "key_sha256": hashlib.sha256(TEST_KEY).hexdigest(), "timezone": "Europe/London",
        })
        self.received_at = datetime(2026, 7, 12, 14, 24, 39, tzinfo=UTC)
        self.message = {
            "channel_idx": 1, "txt_type": 0, "sender_timestamp": 42,
            "text": 'Mobile Radio: @[Home Radio] test: "ready"\nsecond line',
        }

    async def test_sends_to_the_received_slot_with_local_receipt_seconds(self):
        self.replies.record(self.message, self.received_at)
        replied = asyncio.Event()

        async def mark_replied(*_):
            replied.set()

        send = AsyncMock(side_effect=mark_replied)
        task = asyncio.create_task(self.replies.run(send))
        try:
            await asyncio.wait_for(replied.wait(), timeout=1)
            send.assert_awaited_once_with(
                1, 'Received at 2026-07-12 15:24:39\n“@[Home Radio] test: "ready"\nsecond line”',
            )
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    def test_filters_channel_sender_mentions_and_duplicate_events(self):
        for changes in (
            {"channel_idx": 0},
            {"txt_type": 2},
            {"text": "Other Radio: @Home Radio test"},
            {"text": "@Home Radio: test"},
            {"text": "Mobile Radio: Home Radio test"},
            {"text": "Mobile Radio: @Home Radios test"},
            {"text": "Mobile Radio: x@Home Radio test"},
        ):
            self.replies.record({**self.message, **changes}, self.received_at)
        self.assertTrue(self.replies.pending.empty())
        plain = {**self.message, "text": "Mobile Radio: @home radio, test"}
        self.replies.record(plain, self.received_at)
        self.replies.record(plain, self.received_at)
        self.replies.record({**plain, "sender_timestamp": 43}, self.received_at)
        self.assertEqual(self.replies.pending.qsize(), 2)

    def test_quote_fits_one_packet_without_splitting_utf8(self):
        prefix = "@Home Radio " + "x" * 94
        exact = {**self.message, "text": f"Mobile Radio: {prefix}🎵"}
        long = {**exact, "text": exact["text"] + "🎵"}
        self.replies.record(exact, self.received_at)
        self.replies.record(long, self.received_at)
        full_reply = self.replies.pending.get_nowait()
        short_reply = self.replies.pending.get_nowait()
        self.assertTrue(full_reply.endswith(f"“{prefix}🎵”"))
        self.assertEqual(len(f"Home Radio: {full_reply}".encode("utf-8")), 160)
        self.assertTrue(short_reply.endswith(f"“{prefix}…”"))
        self.assertLessEqual(len(f"Home Radio: {short_reply}".encode("utf-8")), 160)

    def test_checks_live_channel_name_and_key(self):
        channel = {"channel_name": "Private", "channel_secret": TEST_KEY}
        self.assertTrue(self.replies.matches_channel("Home Radio", channel))
        self.assertFalse(self.replies.matches_channel("Other Radio", channel))
        self.assertFalse(self.replies.matches_channel("Home Radio", {**channel, "channel_name": "Other"}))
        self.assertFalse(self.replies.matches_channel("Home Radio", {**channel, "channel_secret": bytes(16)}))
