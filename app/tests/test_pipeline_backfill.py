"""Chunked, resumable pipeline backfill (migration 028)."""

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from agent_memory_mcp.scheduler import pipeline_backfill as pb


class _Conn:
    def __init__(self, log):
        self.log = log

    async def execute(self, stmt, params=None):
        self.log.append((str(stmt).split()[0] + " " + str(stmt).split()[1], params))
        return SimpleNamespace(mappings=lambda: SimpleNamespace(first=lambda: None, all=lambda: []))


class _Engine:
    def __init__(self):
        self.log = []

    def begin(self):
        eng = self

        class _Ctx:
            async def __aenter__(self):
                return _Conn(eng.log)

            async def __aexit__(self, *a):
                return False

        return _Ctx()


def _msgs(ids):
    return [{"telegram_msg_id": i} for i in ids]


class RunDomainTests(unittest.IsolatedAsyncioTestCase):
    async def test_resumes_from_cursor_and_finishes(self) -> None:
        engine = _Engine()
        pages = [_msgs(range(101, 103)), _msgs(range(103, 105)), []]
        seen_cursors = []
        seen_days = []

        async def fake_rows(stmt, **p):
            seen_cursors.append(p.get("cursor"))
            seen_days.append(p.get("days"))
            return pages.pop(0)

        stats = SimpleNamespace(entities_extracted=3, relations_extracted=1, errors=[])
        with patch.object(pb, "async_engine", engine), \
             patch.object(pb, "_rows", fake_rows), \
             patch.object(pb, "_ensure_schema", AsyncMock(return_value=object())), \
             patch("agent_memory_mcp.pipeline.pipelines.run_incremental_ingestion",
                   AsyncMock(return_value=stats)) as run, \
             patch("agent_memory_mcp.models.messages.pg_row_to_processed", lambda r, c: r), \
             patch.object(pb.asyncio, "sleep", AsyncMock()):
            done = await pb.run_domain({"id": "d", "channel_id": 1, "pipeline_cursor": 100}, lambda: True)

        self.assertTrue(done)
        self.assertEqual(seen_cursors, [100, 102, 104])  # resumed at 100, advanced per chunk
        self.assertEqual(seen_days, [pb.settings.pipeline_index_days] * 3)  # only the index window
        self.assertEqual(run.await_count, 2)
        advances = [p for s, p in engine.log if s.startswith("UPDATE domains") and p and "cursor" in p]
        self.assertEqual([a["cursor"] for a in advances], [102, 104])
        self.assertEqual(engine.log[-1][1], {"did": "d"})  # _FINISH

    async def test_stop_keeps_cursor(self) -> None:
        engine = _Engine()
        with patch.object(pb, "async_engine", engine), \
             patch.object(pb, "_ensure_schema", AsyncMock(return_value=object())):
            done = await pb.run_domain({"id": "d", "channel_id": 1, "pipeline_cursor": 7}, lambda: False)
        self.assertFalse(done)
        self.assertEqual(engine.log, [])  # nothing reset or finished


class LlmOutageTests(unittest.IsolatedAsyncioTestCase):
    async def test_failed_extraction_does_not_advance(self) -> None:
        engine = _Engine()

        async def fake_rows(stmt, **p):
            return _msgs([201, 202])

        stats = SimpleNamespace(entities_extracted=0, relations_extracted=0,
                                errors=["Extraction failed: all 3 extraction batches failed: 402"])
        with patch.object(pb, "async_engine", engine), \
             patch.object(pb, "_rows", fake_rows), \
             patch.object(pb, "_ensure_schema", AsyncMock(return_value=object())), \
             patch("agent_memory_mcp.pipeline.pipelines.run_incremental_ingestion",
                   AsyncMock(return_value=stats)), \
             patch("agent_memory_mcp.models.messages.pg_row_to_processed", lambda r, c: r):
            with self.assertRaises(pb.ExtractionUnavailable):
                await pb.run_domain({"id": "d", "channel_id": 1, "pipeline_cursor": 200}, lambda: True)
        self.assertEqual(engine.log, [])  # cursor untouched


class ExtractorAllFailedTests(unittest.TestCase):
    def test_all_batches_failed_raises(self) -> None:
        from agent_memory_mcp.pipeline.components.entity_extractor import EntityExtractor

        ex = EntityExtractor()

        async def boom(*a, **k):
            raise RuntimeError("Insufficient Balance")

        ex._extract_batch = boom
        threads = [SimpleNamespace() for _ in range(3)]
        schema = SimpleNamespace(entity_types=[], relation_types=[])
        with self.assertRaises(RuntimeError):
            import asyncio
            asyncio.run(ex._extract_all(threads, schema, "d"))


class OutageVsPoisonTests(unittest.IsolatedAsyncioTestCase):
    async def _loop_once(self, healthy: bool):
        calls = {"count": 0, "sleep": []}

        async def fake_run(domain, is_running):
            raise pb.ExtractionUnavailable("Extraction failed: all batches failed")

        async def fake_count(failures, did):
            calls["count"] += 1

        state = {"n": 0}

        def running():
            state["n"] += 1
            return state["n"] <= 1

        class _E:
            def begin(self):
                class _C:
                    async def __aenter__(s):
                        res = SimpleNamespace(mappings=lambda: SimpleNamespace(
                            first=lambda: {"id": "d", "pipeline_cursor": 5}))
                        return SimpleNamespace(execute=AsyncMock(return_value=res))
                    async def __aexit__(s, *a):
                        return False
                return _C()

        async def fake_sleep(sec):
            calls["sleep"].append(sec)

        with patch.object(pb, "async_engine", _E()), patch.object(pb, "run_domain", fake_run), \
             patch.object(pb, "_count_failure", fake_count), \
             patch.object(pb, "llm_healthy", AsyncMock(return_value=healthy)), \
             patch.object(pb.asyncio, "sleep", fake_sleep):
            await pb.loop(running)
        return calls

    async def test_outage_waits_without_counting(self) -> None:
        calls = await self._loop_once(healthy=False)
        self.assertEqual(calls["count"], 0)
        self.assertIn(pb.EXTRACTION_RETRY_SEC, calls["sleep"])

    async def test_bad_chunk_with_healthy_llm_counts(self) -> None:
        calls = await self._loop_once(healthy=True)
        self.assertEqual(calls["count"], 1)


class IndexWindowTests(unittest.TestCase):
    def test_override_and_default(self) -> None:
        self.assertEqual(pb.index_days({"pipeline_index_days": 730}), 730)
        self.assertEqual(pb.index_days({"pipeline_index_days": None}), pb.settings.pipeline_index_days)
        self.assertEqual(pb.index_days({}), pb.settings.pipeline_index_days)


class SttPauseTests(unittest.TestCase):
    def test_paused_owner_is_skipped_then_released(self) -> None:
        import time

        from agent_memory_mcp.pipeline import media_stt

        media_stt._no_session_until.clear()
        media_stt._no_session_until[42] = time.monotonic() + 100
        media_stt._no_session_until[43] = time.monotonic() - 1
        self.assertEqual(media_stt._skip_owners(), [42])
        media_stt._no_session_until.clear()


if __name__ == "__main__":
    unittest.main()
