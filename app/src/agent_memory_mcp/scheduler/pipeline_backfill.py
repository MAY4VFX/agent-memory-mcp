"""Resumable pipeline backfill for big histories (migration 028).

A first sync of a whole chat (255k messages) used to run the pipeline as one
in-memory pass. A process restart lost all of it, recovery started over from
scratch and pushed the source's next sync an hour out, so new messages
stopped arriving while it ran.

Now:
- messages are stored as they are fetched (unchanged);
- a source that needs the pipeline gets `pipeline_cursor` (last processed
  telegram_msg_id, 0 = from the start);
- this backfill discovers the schema from a recent sample if there is none,
  then runs run_incremental_ingestion over chunks ordered by telegram_msg_id,
  only for the last settings.pipeline_index_days (older history stays in
  Postgres: keyword search + fetch_messages, no paid LLM work),
  saving the cursor after each chunk — a restart resumes, not restarts;
- the incremental sync keeps running meanwhile; for a source in backfill it
  only stores new messages and leaves the pipeline to this loop, which
  reaches them as its cursor moves.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import structlog
from sqlalchemy import text

from agent_memory_mcp.config import settings
from agent_memory_mcp.db import queries
from agent_memory_mcp.db.engine import async_engine

log = structlog.get_logger(__name__)

CHUNK = 2000          # messages per pipeline pass
SCHEMA_SAMPLE = 3000  # most recent messages used to discover a missing schema
BIG_FIRST_SYNC = CHUNK  # a schema-less sync bigger than this goes to backfill

_PICK = text("""
    SELECT * FROM domains
    WHERE is_active AND pipeline_cursor IS NOT NULL
    ORDER BY pipeline_cursor ASC
    LIMIT 1
""")
_CHUNK = text("""
    SELECT * FROM messages
    WHERE domain_id = :did AND telegram_msg_id > :cursor
      AND msg_date >= now() - make_interval(days => :days)
    ORDER BY telegram_msg_id ASC
    LIMIT :n
""")
_RECENT = text("""
    SELECT * FROM messages
    WHERE domain_id = :did
    ORDER BY telegram_msg_id DESC
    LIMIT :n
""")  # schema sample: newest messages regardless of the index window
_ADVANCE = text("""
    UPDATE domains
    SET pipeline_cursor = :cursor,
        entity_count = COALESCE(entity_count, 0) + :ents,
        relation_count = COALESCE(relation_count, 0) + :rels
    WHERE id = :did AND pipeline_cursor IS NOT NULL
""")
_FINISH = text("""
    UPDATE domains SET pipeline_cursor = NULL, pipeline_done_at = now()
    WHERE id = :did
""")
_START = text("""
    UPDATE domains SET pipeline_cursor = 0, entity_count = 0, relation_count = 0
    WHERE id = :did AND pipeline_cursor IS NULL
""")


def index_days(domain: dict) -> int:
    """Index window for a source: its own override, else the global default."""
    return domain.get("pipeline_index_days") or settings.pipeline_index_days


async def start(domain_id) -> None:
    """Put a source into backfill from the beginning (no-op if already in it)."""
    async with async_engine.begin() as conn:
        await conn.execute(_START, {"did": domain_id})
    log.info("pipeline_backfill_queued", domain_id=str(domain_id))


async def queue_needing() -> int:
    """Sources whose pipeline never finished (no schema / 0 entities) → backfill."""
    n = 0
    for d in await queries.get_domains_needing_pipeline(async_engine):
        if d.get("pipeline_cursor") is None:
            await start(d["id"])
            n += 1
    return n


async def _rows(stmt, **params) -> list[dict]:
    async with async_engine.begin() as conn:
        return [dict(r) for r in (await conn.execute(stmt, params)).mappings().all()]


async def _ensure_schema(domain: dict):
    from agent_memory_mcp.models.messages import pg_row_to_processed
    from agent_memory_mcp.models.schema import DomainSchema
    from agent_memory_mcp.pipeline.pipelines import discover_schema, prepare_for_schema

    row = await queries.get_active_schema(async_engine, domain["id"])
    if row:
        return DomainSchema(**row["schema_json"])
    recent = await _rows(_RECENT, did=domain["id"], n=SCHEMA_SAMPLE)
    recent.reverse()
    enriched = await prepare_for_schema([pg_row_to_processed(r, domain["channel_id"]) for r in recent])
    if not enriched:
        return None
    result = await discover_schema(enriched, str(domain["id"]))
    s = result.schema
    await queries.save_channel_schema(
        async_engine, domain["id"],
        schema_json=s.model_dump(),
        detected_domain=result.detected_domain,
        entity_types=[et.model_dump() for et in s.entity_types],
        relation_types=[rt.model_dump() for rt in s.relation_types],
    )
    if result.detected_domain:
        await queries.update_domain(async_engine, domain["id"], domain_type=result.detected_domain)
    return s


class ExtractionUnavailable(Exception):
    """Entity extraction failed as a whole (LLM down / no balance): wait, don't advance."""


EXTRACTION_RETRY_SEC = 900


async def llm_healthy() -> bool:
    """Known-good tiny prompt on the extraction model.

    Tells an outage (no balance, provider down) from a chunk whose content
    makes every batch fail (content filter, parse errors): only the latter
    may count toward skipping the chunk.
    """
    from agent_memory_mcp.config import settings
    from agent_memory_mcp.llm.client import llm_call

    try:
        out = await asyncio.wait_for(
            llm_call(settings.llm_tier1_model, [{"role": "user", "content": "Reply with: ok"}], max_tokens=5),
            timeout=60,
        )
        return bool(out)
    except Exception:
        return False


async def run_domain(domain: dict, is_running) -> bool:
    """Advance one source chunk by chunk. True when finished."""
    from agent_memory_mcp.models.messages import pg_row_to_processed
    from agent_memory_mcp.pipeline.pipelines import run_incremental_ingestion

    did = domain["id"]
    schema = await _ensure_schema(domain)
    if schema is None:
        # Nothing but noise — nothing to index.
        async with async_engine.begin() as conn:
            await conn.execute(_FINISH, {"did": did})
        log.info("pipeline_backfill_done", domain_id=str(did), reason="no clean messages")
        return True

    cursor = domain["pipeline_cursor"] or 0
    while is_running():
        chunk = await _rows(_CHUNK, did=did, cursor=cursor, n=CHUNK, days=index_days(domain))
        if not chunk:
            async with async_engine.begin() as conn:
                await conn.execute(_FINISH, {"did": did})
            log.info("pipeline_backfill_done", domain_id=str(did), cursor=cursor)
            return True
        processed = [pg_row_to_processed(r, domain["channel_id"]) for r in chunk]
        stats = await run_incremental_ingestion(processed, str(did), schema)
        if any(e.startswith("Extraction failed") for e in stats.errors):
            # Advancing now would mark this history indexed without a graph.
            raise ExtractionUnavailable(next(e for e in stats.errors if e.startswith("Extraction failed"))[:300])
        cursor = chunk[-1]["telegram_msg_id"]
        async with async_engine.begin() as conn:
            await conn.execute(_ADVANCE, {
                "did": did, "cursor": cursor,
                "ents": stats.entities_extracted, "rels": stats.relations_extracted,
            })
        log.info(
            "pipeline_backfill_chunk",
            domain_id=str(did), cursor=cursor, messages=len(chunk),
            entities=stats.entities_extracted,
        )
        await asyncio.sleep(1)
    return False


_SKIP = text("""
    UPDATE domains SET pipeline_cursor = (
        SELECT max(telegram_msg_id) FROM (
            SELECT telegram_msg_id FROM messages
            WHERE domain_id = :did AND telegram_msg_id > :cursor
              AND msg_date >= now() - make_interval(days => :days)
            ORDER BY telegram_msg_id ASC LIMIT :n
        ) c
    )
    WHERE id = :did AND pipeline_cursor = :cursor
""")
_CURSOR = text("SELECT pipeline_cursor, pipeline_index_days FROM domains WHERE id = :did")


async def _count_failure(failures: dict, did) -> None:
    """Count a failed chunk at the source's *current* cursor; skip it at the cap."""
    async with async_engine.begin() as conn:
        row = (await conn.execute(_CURSOR, {"did": did})).mappings().first()
    cursor = row["pipeline_cursor"] if row else None
    if cursor is None:
        return
    key = (did, cursor)
    failures[key] = failures.get(key, 0) + 1
    if failures[key] >= MAX_CHUNK_FAILURES:
        async with async_engine.begin() as conn:
            await conn.execute(_SKIP, {"did": did, "cursor": cursor, "n": CHUNK,
                                       "days": index_days(dict(row))})
        log.error("pipeline_backfill_chunk_skipped", domain_id=str(did), cursor=cursor)
        failures.pop(key, None)
MAX_CHUNK_FAILURES = 3


async def loop(is_running) -> None:
    """One source at a time (LLM extraction + embeddings are the heavy part).

    A chunk that fails MAX_CHUNK_FAILURES times in a row is skipped (logged),
    so one poison chunk can't pin the backfill forever.
    """
    failures: dict[tuple, int] = {}
    await asyncio.sleep(30)
    while is_running():
        row = None
        try:
            async with async_engine.begin() as conn:
                row = (await conn.execute(_PICK)).mappings().first()
            if row is None:
                await asyncio.sleep(60)
                continue
            await run_domain(dict(row), is_running)
        except ExtractionUnavailable as e:
            if not await llm_healthy():
                # Outage: not this chunk's fault — no skip counting, just wait.
                log.warning("pipeline_backfill_waiting_for_llm", domain_id=str(row["id"]), error=str(e))
                await asyncio.sleep(EXTRACTION_RETRY_SEC)
                continue
            # LLM answers fine, this chunk doesn't: counts like any failure.
            log.warning("pipeline_backfill_chunk_extraction_failed", domain_id=str(row["id"]), error=str(e))
            await _count_failure(failures, row["id"])
            await asyncio.sleep(120)
        except Exception:
            log.exception("pipeline_backfill_error")
            if row is not None:
                try:
                    await _count_failure(failures, row["id"])
                except Exception:
                    log.exception("pipeline_backfill_count_failed")
            await asyncio.sleep(120)
