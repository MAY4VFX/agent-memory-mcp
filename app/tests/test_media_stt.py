"""Media speech-to-text helpers (issue #30, step 2)."""

import unittest
from unittest.mock import AsyncMock, patch

from agent_memory_mcp.pipeline import media_stt


class SkipReasonTests(unittest.TestCase):
    def test_small_voice_is_taken(self) -> None:
        self.assertIsNone(media_stt.skip_reason({"size": 50_000, "duration": 42}))

    def test_too_big_or_too_long_is_skipped(self) -> None:
        with patch.object(media_stt.settings, "media_stt_max_mb", 50), \
             patch.object(media_stt.settings, "media_stt_max_duration_sec", 1200):
            self.assertIn("size", media_stt.skip_reason({"size": 60 * 1024 * 1024}))
            self.assertIn("duration", media_stt.skip_reason({"duration": 3600}))

    def test_call_recording_is_not_skipped_by_default(self) -> None:
        # 801 MB / 161 min call — skipped under the old 50 MB / 20 min caps.
        self.assertIsNone(media_stt.skip_reason({"size": 801 * 1024 * 1024, "duration": 161 * 60}))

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

    def setUp(self) -> None:
        import tempfile
        fd, self.path = tempfile.mkstemp()
        import os
        os.close(fd)

    def tearDown(self) -> None:
        import os
        if os.path.exists(self.path):
            os.remove(self.path)

    async def test_replaced_file_is_refused(self) -> None:
        with self.assertRaises(media_stt.MediaChanged):
            await media_stt._download(self._client(2, 100, [b"x"]), self._row(1), self.path)

    async def test_live_size_over_limit_is_refused(self) -> None:
        with patch.object(media_stt.settings, "media_stt_max_mb", 1):
            with self.assertRaises(media_stt.MediaChanged):
                await media_stt._download(self._client(1, 5 * 1024 * 1024, [b"x"]), self._row(), self.path)

    async def test_download_is_cut_at_limit(self) -> None:
        with patch.object(media_stt.settings, "media_stt_max_mb", 1):
            chunks = [b"x" * 600_000, b"x" * 600_000]
            with self.assertRaises(media_stt.MediaChanged):
                await media_stt._download(self._client(1, 100, chunks), self._row(), self.path)

    async def test_ok_download(self) -> None:
        ok = await media_stt._download(self._client(1, 3, [b"ab", b"c"]), self._row(), self.path)
        self.assertTrue(ok)
        with open(self.path, "rb") as fh:
            self.assertEqual(fh.read(), b"abc")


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



class VisperAsyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_task_is_polled_until_success(self) -> None:
        import httpx

        calls = []

        def handler(req):
            calls.append(req.url.path)
            if req.method == "POST":
                return httpx.Response(202, json={"task_id": "t1", "status": "processing"})
            if len(calls) < 3:
                return httpx.Response(200, json={"task_id": "t1", "status": "pending"})
            return httpx.Response(200, json={"task_id": "t1", "status": "success",
                                             "result": {"text": "созвон", "language": "ru"}})

        real = httpx.AsyncClient
        transport = httpx.MockTransport(handler)
        with patch.object(media_stt.httpx, "AsyncClient", lambda **kw: real(transport=transport)), \
             patch.object(media_stt.settings, "visper_endpoint", "http://v"), \
             patch.object(media_stt.asyncio, "sleep", AsyncMock()):
            out = await media_stt.transcribe(b"x", "audio.ogg", "audio/ogg", 9660)
        self.assertEqual(out["text"], "созвон")
        self.assertEqual(calls[0], "/v1/audio/transcriptions")
        self.assertTrue(all(c == "/v1/audio/tasks/t1" for c in calls[1:]))


class ExtractAudioTests(unittest.IsolatedAsyncioTestCase):
    async def test_silent_video_raises_no_audio(self) -> None:
        import os, shutil, subprocess, tempfile
        if not shutil.which("ffmpeg"):
            self.skipTest("ffmpeg not installed")
        d = tempfile.mkdtemp()
        silent = os.path.join(d, "silent.mp4")
        subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "color=c=black:s=64x64:d=1",
                        "-c:v", "libx264", silent], check=True)
        with self.assertRaises(media_stt.NoAudioTrack):
            await media_stt.extract_audio(silent)
        talk = os.path.join(d, "talk.mp4")
        subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "color=c=black:s=64x64:d=2",
                        "-f", "lavfi", "-i", "sine=frequency=440:duration=2", "-shortest",
                        "-c:v", "libx264", "-c:a", "aac", talk], check=True)
        ogg = await media_stt.extract_audio(talk)
        self.assertTrue(ogg.startswith(b"OggS"))
        # a chat "video" that is really a concat list must not be followed
        evil = os.path.join(d, "evil.mp4")
        with open(evil, "w") as fh:
            fh.write("ffconcat version 1.0\nfile '/etc/hosts'\n")
        with self.assertRaises(ValueError):
            await media_stt.extract_audio(evil)
        shutil.rmtree(d)


if __name__ == "__main__":
    unittest.main()
