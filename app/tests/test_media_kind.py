"""Media kind and metadata (issue #30, step 1).

In Telethon a voice note, a round video, a sticker, a GIF and an audio file
are all documents, so checking `msg.document` first filed every one of them
as "document". Metadata was only kept for messages with text, so a voice
note without a caption left no trace of what it was.
"""

import unittest
from types import SimpleNamespace

from sqlalchemy.dialects import postgresql

from agent_memory_mcp.collector.client import _content_type, extract_media_info
from agent_memory_mcp.pipeline.components.noise_filter import _NOISE_TYPES

_DOC = SimpleNamespace(id=555)
_ATTRS = ("voice", "video_note", "sticker", "gif", "audio", "video", "photo", "poll", "geo")


def _msg(document=None, photo=None, media=None, file=None, **flags):
    base = {a: None for a in _ATTRS}
    for k, v in flags.items():
        base[k] = v
    return SimpleNamespace(document=document, photo=photo, media=media, file=file, **{
        k: v for k, v in base.items() if k != "photo"
    })


class ContentTypeTests(unittest.TestCase):
    def test_document_backed_kinds_are_not_document(self) -> None:
        for kind in ("voice", "video_note", "sticker", "gif", "audio", "video"):
            with self.subTest(kind=kind):
                m = _msg(document=_DOC, **{kind: _DOC})
                self.assertEqual(_content_type(m), kind)

    def test_round_video_is_also_video_in_telethon_but_stays_video_note(self) -> None:
        m = _msg(document=_DOC, video_note=_DOC, video=_DOC)
        self.assertEqual(_content_type(m), "video_note")

    def test_plain_file_is_document(self) -> None:
        self.assertEqual(_content_type(_msg(document=_DOC)), "document")

    def test_photo(self) -> None:
        self.assertEqual(_content_type(_msg(photo=SimpleNamespace(id=1))), "photo")

    def test_link_preview_is_text_not_photo(self) -> None:
        from telethon.tl.types import MessageMediaWebPage, WebPageEmpty

        m = _msg(photo=SimpleNamespace(id=1), media=MessageMediaWebPage(webpage=WebPageEmpty(id=1)))
        self.assertEqual(_content_type(m), "text")


class MediaInfoTests(unittest.TestCase):
    def test_voice_without_caption_keeps_metadata(self) -> None:
        f = SimpleNamespace(mime_type="audio/ogg", size=48000, duration=42,
                            name=None, width=None, height=None)
        m = _msg(document=_DOC, voice=_DOC, file=f)
        info = extract_media_info(m, _content_type(m))
        self.assertEqual(info, {
            "kind": "voice", "file_id": 555, "mime_type": "audio/ogg",
            "size": 48000, "duration": 42,
        })

    def test_text_has_no_media(self) -> None:
        self.assertIsNone(extract_media_info(_msg(), "text"))

    def test_round_video_is_not_noise_by_type(self) -> None:
        self.assertNotIn("video_note", _NOISE_TYPES)


class BulkInsertSqlTests(unittest.TestCase):
    def test_resync_fills_media_and_corrects_kind(self) -> None:
        from unittest.mock import AsyncMock, MagicMock, patch

        from agent_memory_mcp.db import queries

        captured = {}

        class _Conn:
            async def execute(self, stmt, rows):
                captured["sql"] = str(stmt.compile(dialect=postgresql.dialect()))

        class _Ctx:
            async def __aenter__(self):
                return _Conn()

            async def __aexit__(self, *a):
                return False

        engine = MagicMock()
        engine.begin = lambda: _Ctx()
        import asyncio

        asyncio.run(queries.bulk_insert_messages(engine, [{"telegram_msg_id": 1}]))
        sql = captured["sql"]
        self.assertIn("ON CONFLICT", sql)
        self.assertIn("coalesce(messages.media, excluded.media)", sql)
        self.assertIn("CASE WHEN", sql)



class MediaNullTests(unittest.TestCase):
    def test_none_media_is_sql_null(self) -> None:
        from agent_memory_mcp.db.tables import messages

        self.assertTrue(messages.c.media.type.none_as_null)


if __name__ == "__main__":
    unittest.main()
