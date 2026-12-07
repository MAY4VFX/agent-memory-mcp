"""Agent-side media helpers (issue #30, steps 3–5)."""

import asyncio
import time
import unittest
from unittest.mock import patch

from agent_memory_mcp.memory_api import media as M


class SignedUrlTests(unittest.TestCase):
    def test_roundtrip(self) -> None:
        url, exp = M.signed_url("abc")
        sig = url.split("sig=")[1]
        self.assertTrue(M.verify("abc", exp, sig))

    def test_other_message_or_tampered_sig_fails(self) -> None:
        url, exp = M.signed_url("abc")
        sig = url.split("sig=")[1]
        self.assertFalse(M.verify("abd", exp, sig))
        self.assertFalse(M.verify("abc", exp + 1, sig))
        self.assertFalse(M.verify("abc", exp, "0" * 64))

    def test_lan_url_same_signature_or_none(self) -> None:
        url, exp = M.signed_url("abc")
        with patch.object(M.settings, "lan_base_url", "http://10.0.0.5:8005/"):
            lan = M.lan_url("abc", exp)
        self.assertEqual(lan, "http://10.0.0.5:8005" + url[url.index("/api/"):])
        with patch.object(M.settings, "lan_base_url", ""):
            self.assertIsNone(M.lan_url("abc", exp))

    def test_expired_fails(self) -> None:
        exp = int(time.time()) - 1
        self.assertFalse(M.verify("abc", exp, M.sign("abc", exp)))


class MergeAnalysisTests(unittest.TestCase):
    def test_first_analysis_appends(self) -> None:
        content, block = M.merge_analysis("правки", None, "photo", "кадр 12, тень слишком жёсткая")
        self.assertEqual(content, "правки\n\n[фото, разбор агента] кадр 12, тень слишком жёсткая")
        self.assertEqual(block, "[фото, разбор агента] кадр 12, тень слишком жёсткая")

    def test_second_analysis_replaces_first(self) -> None:
        c1, b1 = M.merge_analysis("правки", None, "photo", "v1")
        c2, _ = M.merge_analysis(c1, b1, "photo", "v2")
        self.assertEqual(c2, "правки\n\n[фото, разбор агента] v2")

    def test_keeps_transcript_block(self) -> None:
        base = "[кружок 0:30, расшифровка] вот тут"
        c, _ = M.merge_analysis(base, None, "video_note", "на экране таймлайн")
        self.assertTrue(c.startswith(base))


class FlagsAndBlockTests(unittest.TestCase):
    def test_default_ingest(self) -> None:
        self.assertTrue(M.media_ingest_on({"peer_type": "user"}))
        self.assertTrue(M.media_ingest_on({"peer_type": "chat"}))
        self.assertFalse(M.media_ingest_on({"peer_type": "channel"}))
        self.assertTrue(M.media_ingest_on({"peer_type": "channel", "media_ingest": True}))
        self.assertFalse(M.media_ingest_on({"peer_type": "user", "media_ingest": False}))

    def test_media_block(self) -> None:
        b = M.media_block({"media": {"kind": "voice", "duration": 42, "file_id": 5, "stt": "done",
                                     "transcript": "x"}})
        self.assertEqual(b, {"kind": "voice", "duration": 42, "transcript_status": "done",
                             "agent_analysis": False})
        self.assertIsNone(M.media_block({"media": None}))


class SaveAnalysisValidationTests(unittest.TestCase):
    def test_empty_or_no_media_rejected(self) -> None:
        with self.assertRaises(ValueError):
            asyncio.run(M.save_analysis({"media": {"kind": "photo"}}, "   "))
        with self.assertRaises(ValueError):
            asyncio.run(M.save_analysis({"media": None}, "text"))


class ImageResultTests(unittest.TestCase):
    """FastMCP turns [json, Image] into a text block plus an image block."""

    def test_tool_returns_text_and_image(self) -> None:
        from fastmcp import Client, FastMCP
        from fastmcp.utilities.types import Image

        srv = FastMCP("t")

        @srv.tool()
        async def pic() -> list:
            return ['{"ok": 1}', Image(data=b"\xff\xd8\xff\xe0fake", format="jpeg")]

        async def run():
            async with Client(srv) as c:
                return await c.call_tool("pic", {})

        res = asyncio.run(run())
        types = [getattr(b, "type", None) for b in res.content]
        self.assertIn("text", types)
        self.assertIn("image", types)


class FillOnDemandTests(unittest.IsolatedAsyncioTestCase):
    async def test_old_message_gets_metadata_from_telegram(self) -> None:
        from unittest.mock import AsyncMock

        from telethon.tl import types as T
        from telethon.tl.custom.message import Message

        doc = T.Document(id=9, access_hash=1, file_reference=b"", date=None, mime_type="application/pdf",
                         size=2048, dc_id=2, attributes=[T.DocumentAttributeFilename("brief.pdf")])
        msg = Message(id=5, peer_id=T.PeerUser(1), message="", media=T.MessageMediaDocument(document=doc))
        executed = []

        class _Conn:
            async def execute(self, stmt, params):
                executed.append(params)

        class _Ctx:
            async def __aenter__(self):
                return _Conn()

            async def __aexit__(self, *a):
                return False

        engine = type("E", (), {"begin": lambda self: _Ctx()})()
        row = {"id": "m1", "media": None, "content_type": "document"}
        with patch.object(M, "_live_message", AsyncMock(return_value=(object(), msg))), \
             patch.object(M, "async_engine", engine):
            info = await M.fill_media_on_demand(row)
        self.assertEqual(info["kind"], "document")
        self.assertEqual(info["file_name"], "brief.pdf")
        self.assertEqual(row["media"]["file_id"], 9)
        self.assertEqual(executed[0]["ctype"], "document")

    async def test_no_file_returns_none(self) -> None:
        from unittest.mock import AsyncMock

        with patch.object(M, "_live_message", AsyncMock(return_value=(object(), None))):
            self.assertIsNone(await M.fill_media_on_demand({"id": "m1", "media": None}))


if __name__ == "__main__":
    unittest.main()
