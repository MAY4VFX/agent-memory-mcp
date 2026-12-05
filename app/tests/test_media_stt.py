"""Media speech-to-text helpers (issue #30, step 2)."""

import unittest
from unittest.mock import patch

from agent_memory_mcp.pipeline import media_stt


class SkipReasonTests(unittest.TestCase):
    def test_small_voice_is_taken(self) -> None:
        self.assertIsNone(media_stt.skip_reason({"size": 50_000, "duration": 42}))

    def test_too_big_or_too_long_is_skipped(self) -> None:
        with patch.object(media_stt.settings, "media_stt_max_mb", 50), \
             patch.object(media_stt.settings, "media_stt_max_duration_sec", 1200):
            self.assertIn("size", media_stt.skip_reason({"size": 60 * 1024 * 1024}))
            self.assertIn("duration", media_stt.skip_reason({"duration": 3600}))

    def test_missing_metadata_is_not_a_reason_to_skip(self) -> None:
        self.assertIsNone(media_stt.skip_reason({}))


class MergeTranscriptTests(unittest.TestCase):
    def test_voice_without_caption(self) -> None:
        self.assertEqual(
            media_stt.merge_transcript("", "voice", 42, "привет, правки по шоту"),
            "[голосовое 0:42, расшифровка] привет, правки по шоту",
        )

    def test_caption_is_kept_first(self) -> None:
        self.assertEqual(
            media_stt.merge_transcript("смотри", "video_note", 61, "вот тут"),
            "смотри\n\n[кружок 1:01, расшифровка] вот тут",
        )

    def test_silence_leaves_text_as_is(self) -> None:
        self.assertEqual(media_stt.merge_transcript("подпись", "video", 10, ""), "подпись")


class UploadNameTests(unittest.TestCase):
    def test_extension_from_mime(self) -> None:
        self.assertEqual(media_stt.upload_name({"kind": "voice", "mime_type": "audio/ogg"}), "voice.ogg")
        self.assertEqual(media_stt.upload_name({"kind": "video_note", "mime_type": "video/mp4"}), "video_note.mp4")

    def test_unknown_mime_falls_back_by_kind(self) -> None:
        self.assertEqual(media_stt.upload_name({"kind": "voice"}), "voice.ogg")
        self.assertEqual(media_stt.upload_name({"kind": "video", "mime_type": "x/y"}), "video.mp4")


class DownloadGuardTests(unittest.IsolatedAsyncioTestCase):
    """Limits hold on the live message, not just on what was stored at sync."""

    def _client(self, doc_id: int, size: int, chunks: list[bytes]):
        from types import SimpleNamespace

        doc = SimpleNamespace(id=doc_id)
        msg = SimpleNamespace(media=object(), document=doc, photo=None,
                              file=SimpleNamespace(size=size, duration=10))

        class _C:
            async def get_entity(self, peer):
                return peer

            async def get_messages(self, entity, ids):
                return msg

            async def iter_download(self, what):
                for c in chunks:
                    yield c

        return _C()

    def _row(self, file_id=1):
        return {"channel_id": 5, "peer_type": "user", "channel_username": None,
                "telegram_msg_id": 9, "media": {"file_id": file_id}}

    async def test_replaced_file_is_refused(self) -> None:
        with self.assertRaises(media_stt.MediaChanged):
            await media_stt._download(self._client(2, 100, [b"x"]), self._row(1))

    async def test_live_size_over_limit_is_refused(self) -> None:
        with patch.object(media_stt.settings, "media_stt_max_mb", 1):
            with self.assertRaises(media_stt.MediaChanged):
                await media_stt._download(self._client(1, 5 * 1024 * 1024, [b"x"]), self._row())

    async def test_download_is_cut_at_limit(self) -> None:
        with patch.object(media_stt.settings, "media_stt_max_mb", 1):
            chunks = [b"x" * 600_000, b"x" * 600_000]
            with self.assertRaises(media_stt.MediaChanged):
                await media_stt._download(self._client(1, 100, chunks), self._row())

    async def test_ok_download(self) -> None:
        data = await media_stt._download(self._client(1, 3, [b"ab", b"c"]), self._row())
        self.assertEqual(data, b"abc")


class VisperErrorTests(unittest.IsolatedAsyncioTestCase):
    """A 500 for one undecodable file must not stall the whole queue."""

    def _patch_client(self, status: int):
        import httpx

        real = httpx.AsyncClient
        transport = httpx.MockTransport(lambda req: httpx.Response(status, json={"error": "x"}))
        return patch.object(media_stt.httpx, "AsyncClient",
                            lambda **kw: real(transport=transport))

    async def test_500_with_healthy_visper_is_a_file_error(self) -> None:
        with self._patch_client(500), patch.object(media_stt, "visper_healthy", return_value=True), \
             patch.object(media_stt.settings, "visper_endpoint", "http://v"):
            with self.assertRaises(ValueError):
                await media_stt.transcribe(b"x", "video.mp4", "video/mp4")

    async def test_500_with_visper_down_waits(self) -> None:
        with self._patch_client(500), patch.object(media_stt, "visper_healthy", return_value=False), \
             patch.object(media_stt.settings, "visper_endpoint", "http://v"):
            with self.assertRaises(media_stt.VisperUnavailable):
                await media_stt.transcribe(b"x", "video.mp4", "video/mp4")


if __name__ == "__main__":
    unittest.main()
