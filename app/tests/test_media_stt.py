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


if __name__ == "__main__":
    unittest.main()
