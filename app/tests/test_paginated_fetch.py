"""Pagination must count service messages the way Telegram does.

Observed in production: iter_messages(limit=3000) returns MessageService
items (calls, pins, joins) too, but only Message went into the chunk, so a
full page came back as 2998 and `len(chunk) < batch_limit` ended the whole
history fetch after the first page (a DM cut at 2998, a group at 2949).
"""

import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from agent_memory_mcp.collector import client as client_mod
from agent_memory_mcp.collector.client import TelegramCollector


class _Msg:
    def __init__(self, msg_id: int, date: datetime):
        self.id = msg_id
        self.date = date
        self.sender_id = 1
        self.text = ""
        self.reply_to = None


class _Service:
    def __init__(self, msg_id: int, date: datetime):
        self.id = msg_id
        self.date = date


class _FakeClient:
    """Newest-first history; ids divisible by `service_every` are service items."""

    def __init__(self, total: int, service_every: int):
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.items = [
            (_Service if i % service_every == 0 else _Msg)(i, base + timedelta(minutes=i))
            for i in range(total, 0, -1)
        ]
        self.calls: list[dict] = []

    async def iter_messages(self, entity, limit, min_id, offset_id, **kw):
        self.calls.append({"limit": limit, "offset_id": offset_id})
        page = [m for m in self.items if offset_id == 0 or m.id < offset_id]
        for m in page[:limit]:
            yield m


def _patches():
    return (
        patch.object(client_mod, "Message", _Msg),
        patch.object(client_mod, "extract_sender_info", lambda m: {}),
        patch.object(client_mod, "extract_fwd_info", lambda m: {}),
        patch.object(client_mod, "_content_type", lambda m: "text"),
    )


class PaginatedFetchTests(unittest.IsolatedAsyncioTestCase):
    async def _fetch(self, fake, **kw):
        collector = TelegramCollector.__new__(TelegramCollector)
        p1, p2, p3, p4 = _patches()
        with p1, p2, p3, p4:
            return await collector._paginated_fetch(
                fake, entity=None, channel_id=7, limit=kw.get("limit"),
                min_id=0, since_date=kw.get("since_date"), chunk_pause=0,
            )

    async def test_service_messages_do_not_stop_after_first_chunk(self) -> None:
        fake = _FakeClient(total=7000, service_every=1000)  # 7 service items
        result = await self._fetch(fake)
        self.assertEqual(len(result), 7000 - 7)
        self.assertEqual(len(fake.calls), 3)  # 3000 + 3000 + 1000
        self.assertEqual(result[0].message_id, 1)  # oldest first

    async def test_page_of_only_service_items_still_advances(self) -> None:
        fake = _FakeClient(total=6000, service_every=1)  # all service
        fake.items[3000:] = [_Msg(m.id, m.date) for m in fake.items[3000:]]
        result = await self._fetch(fake)
        self.assertEqual(len(result), 3000)
        self.assertEqual(fake.calls[1]["offset_id"], 3001)  # not back to 0


if __name__ == "__main__":
    unittest.main()
