"""Periodic sync scheduler for incremental ingestion."""

from __future__ import annotations

import asyncio
import re
from datetime import datetime, timedelta, timezone

import structlog

from agent_memory_mcp.config import settings
from agent_memory_mcp.db import queries
from agent_memory_mcp.db.engine import async_engine
from agent_memory_mcp.models.messages import pg_row_to_processed, telegram_to_processed
from agent_memory_mcp.models.schema import DomainSchema

_HASHTAG_RE = re.compile(r"#(\w+)", re.UNICODE)

log = structlog.get_logger()


def _depth_to_date(depth: str) -> datetime | None:
    """Convert sync depth string to cutoff date."""
    now = datetime.now(timezone.utc)
    mapping = {
        "1w": timedelta(weeks=1),
        "1m": timedelta(days=30),
        "3m": timedelta(days=90),
        "6m": timedelta(days=180),
        "1y": timedelta(days=365),
        "3y": timedelta(days=1095),
    }
    delta = mapping.get(depth)
    return (now - delta) if delta else None


def _should_mark_synced(
    *, has_messages: bool, last_msg_id: int, min_id: int, widened: bool, since_date
) -> bool:
    """Whether this run counts as "the source has been synced at least once".

    Messages — now or on an earlier run — obviously count. A *first* run that
    reached the end of history and still found nothing counts too: otherwise an
    empty source keeps ``last_synced_at = NULL`` forever, so every cycle re-opens
    a takeout session (one per account) and re-scans its whole history, and the
    bot shows it as "not synced yet" for good.
    """
    if has_messages or last_msg_id > 0:
        return True
    # First pass with no depth cutoff, or the widened pass that dropped it,
    # has seen everything there is to see.
    return min_id == 0 and (widened or since_date is None)


_PARTICIPANTS_MIN_INTERVAL = timedelta(hours=24)


def _should_sync_participants(
    *,
    peer_type: str,
    participants_synced_at: datetime | None,
    participants_sync_status: str | None = None,
    now: datetime | None = None,
) -> bool:
    """Whether to (re)pull chat membership on this run — issue #28.

    Not on every sync tick: the first attempt happens the first time a
    source is seen (``participants_synced_at`` is None), then at most once a
    day per source regardless of how often messages sync — pulling on every
    tick across 225 sources would be a needless extra Telegram request per
    chat per cycle and a direct road to FloodWait.

    ``peer_type="user"`` (1:1 dialogs) has no membership concept at all, so
    it's recorded ("not_applicable") exactly once and never rechecked.
    """
    if peer_type == "user":
        return participants_sync_status is None
    if participants_synced_at is None:
        return True
    now = now or datetime.now(timezone.utc)
    return now - participants_synced_at >= _PARTICIPANTS_MIN_INTERVAL


_TOPICS_REFRESH_INTERVAL = timedelta(hours=6)      # forum: catch renames
_TOPICS_NEW_TOPIC_INTERVAL = timedelta(minutes=15)  # forum: unknown topic seen
_TOPICS_ERROR_RETRY = timedelta(hours=1)
_TOPICS_NOT_FORUM_RECHECK = timedelta(hours=24)     # a group may turn forum on


def _should_sync_topics(
    *,
    peer_type: str,
    synced_at: datetime | None,
    status: str | None,
    has_unknown_topics: bool = False,
    now: datetime | None = None,
) -> bool:
    """Whether to (re)pull real forum topic titles on this run.

    Not on every sync tick (one GetForumTopics request per chat per cycle over
    hundreds of sources is a road to FloodWait):
    - never pulled yet → now (this is also the post-deploy backfill);
    - a forum (status ok) → every 6h to pick up renames, or after 15 min when
      freshly synced messages carry a topic_id with no stored title (new topic);
    - not a forum → once a day (forum mode can be switched on later);
    - last attempt failed → retry after 1h.
    Basic groups / 1:1 dialogs can't have topics — never asked.
    """
    if peer_type != "channel":
        return False
    if synced_at is None:
        return True
    elapsed = (now or datetime.now(timezone.utc)) - synced_at
    if status == "ok":
        if has_unknown_topics:
            return elapsed >= _TOPICS_NEW_TOPIC_INTERVAL
        return elapsed >= _TOPICS_REFRESH_INTERVAL
    if status == "not_applicable":
        return elapsed >= _TOPICS_NOT_FORUM_RECHECK
    return elapsed >= _TOPICS_ERROR_RETRY


class SyncScheduler:
    def __init__(self, collector=None, bot=None) -> None:
        self._running = False
        self._collector = collector  # shared TelegramCollector from __main__
        self._bot = bot  # aiogram Bot for digest sending
        self._last_digest_check_hour: int | None = None
        # Serialize Telethon fetch — only 1 at a time (takeout is 1-per-account)
        self._fetch_semaphore = asyncio.Semaphore(1)
        # Track domains currently being synced to prevent duplicate tasks
        self._syncing_domains: set = set()
        # asyncio only keeps weak references to tasks. Retain sync tasks until
        # their callbacks run, otherwise a pending task can be garbage-collected
        # and permanently leak its in-flight domain slot.
        self._sync_tasks: set[asyncio.Task] = set()
        # Owners whose chats need (re)classification after a new source's first
        # sync — drained once per loop so a folder of N chats classifies once.
        self._classify_pending: set = set()
        self._media_stt_task: asyncio.Task | None = None  # issue #30
        self._media_backfill_task: asyncio.Task | None = None

    def _spawn_incremental(self, domain: dict) -> asyncio.Task:
        """Start and retain one incremental sync until it finishes."""
        domain_id = domain["id"]
        self._syncing_domains.add(domain_id)
        task = asyncio.create_task(
            self._run_incremental(domain),
            name=f"sync_{domain_id}",
        )
        self._sync_tasks.add(task)
        task.add_done_callback(
            lambda completed, did=domain_id: self._sync_task_done(completed, did)
        )
        return task

    def _sync_task_done(self, task: asyncio.Task, domain_id) -> None:
        """Release task/domain bookkeeping even after cancellation."""
        self._sync_tasks.discard(task)
        self._syncing_domains.discard(domain_id)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            log.error(
                "incremental_sync_task_failed",
                domain_id=str(domain_id),
                error=str(exc),
            )

    async def _fetch_bounded(self, collector, **kwargs):
        """Fetch messages under a hard timeout.

        At most ``scheduler_max_concurrent`` syncs run at once. A Telethon call
        that never returns holds its slot forever, and once every slot is held
        the scheduler stops starting anything at all — ``eligible=234,
        started=0`` while nothing progresses. Bounding the fetch turns that
        deadlock into an ordinary failed job that retries with backoff.
        """
        timeout = settings.scheduler_fetch_timeout
        try:
            return await asyncio.wait_for(collector.fetch_messages(**kwargs), timeout)
        except TimeoutError:
            raise TimeoutError(f"fetch_messages exceeded {timeout}s") from None

    async def _sync_participants(self, domain: dict, collector) -> None:
        """Refresh a domain's chat-membership snapshot, throttled — issue #28.

        Never raises: a participants failure must never abort message sync.
        Instead the outcome (including *why* it failed) is recorded on the
        domain so ``list_participants`` can tell an agent "needs admin
        rights" instead of silently returning an empty list.
        """
        domain_id = domain["id"]
        peer_type = domain.get("peer_type") or "channel"
        if not _should_sync_participants(
            peer_type=peer_type,
            participants_synced_at=domain.get("participants_synced_at"),
            participants_sync_status=domain.get("participants_sync_status"),
        ):
            return

        try:
            # Bounded exactly like the message fetch: a Telethon call that never
            # returns is not an exception, so `except` below would not catch it —
            # it would just hold this scheduler slot forever. Three such tasks
            # deadlocked the whole pipeline once already (issue #21).
            result = await asyncio.wait_for(
                collector.iter_participants(
                    channel_id=domain["channel_id"],
                    peer_type=peer_type,
                    channel_username=domain.get("channel_username"),
                ),
                settings.scheduler_fetch_timeout,
            )
        except TimeoutError:
            log.error(
                "participants_sync_timeout",
                domain_id=str(domain_id),
                timeout=settings.scheduler_fetch_timeout,
            )
            result = {
                "status": "error",
                "participants": [],
                "reason": f"iter_participants exceeded {settings.scheduler_fetch_timeout}s",
            }
        except Exception as e:
            log.exception("participants_sync_unexpected_error", domain_id=str(domain_id))
            result = {"status": "error", "participants": [], "reason": str(e)[:500]}

        if result["status"] == "ok" and result["participants"]:
            try:
                await queries.bulk_upsert_participants(
                    async_engine, domain_id, result["participants"],
                )
            except Exception:
                log.exception("participants_upsert_failed", domain_id=str(domain_id))
                result = {
                    "status": "error",
                    "participants": [],
                    "reason": "не удалось сохранить участников в БД",
                }

        try:
            await queries.update_domain(
                async_engine,
                domain_id,
                participants_synced_at=datetime.now(timezone.utc),
                participants_sync_status=result["status"],
                participants_sync_error=result.get("reason"),
            )
        except Exception:
            log.exception("participants_domain_update_failed", domain_id=str(domain_id))
            return

        log.info(
            "participants_sync_done",
            domain_id=str(domain_id),
            status=result["status"],
            count=len(result["participants"]),
        )

    async def _sync_forum_topics(
        self, domain: dict, collector, topic_ids: set[int] | None = None,
    ) -> None:
        """Refresh a chat's real forum topic titles, throttled.

        ``topic_ids`` — topic ids seen in the messages just synced; one without
        a stored title means a new topic and shortens the throttle. Never
        raises: titles are an enrichment, a failure must not fail the sync.
        """
        domain_id = domain["id"]
        peer_type = domain.get("peer_type") or "channel"
        channel_id = domain["channel_id"]
        if peer_type != "channel":
            return
        try:
            has_unknown = False
            if topic_ids and domain.get("forum_topics_sync_status") == "ok":
                known = await queries.get_known_topic_ids(
                    async_engine, channel_id, sorted(topic_ids),
                )
                has_unknown = bool(set(topic_ids) - known)
            if not _should_sync_topics(
                peer_type=peer_type,
                synced_at=domain.get("forum_topics_synced_at"),
                status=domain.get("forum_topics_sync_status"),
                has_unknown_topics=has_unknown,
            ):
                return

            fetch = getattr(collector, "fetch_forum_topics", None)
            if fetch is None:
                return
            try:
                # Bounded like every other Telethon call here (issue #21).
                result = await asyncio.wait_for(
                    fetch(
                        channel_id=channel_id,
                        peer_type=peer_type,
                        channel_username=domain.get("channel_username"),
                    ),
                    settings.scheduler_fetch_timeout,
                )
            except TimeoutError:
                result = {
                    "status": "error", "topics": [],
                    "reason": f"fetch_forum_topics exceeded {settings.scheduler_fetch_timeout}s",
                }

            if result.get("status") == "ok" and result.get("topics"):
                await queries.upsert_forum_topics(async_engine, channel_id, result["topics"])

            await queries.update_domain(
                async_engine,
                domain_id,
                forum_topics_synced_at=datetime.now(timezone.utc),
                forum_topics_sync_status=result.get("status") or "error",
            )
            log.info(
                "forum_topics_sync_done",
                domain_id=str(domain_id),
                status=result.get("status"),
                count=len(result.get("topics") or []),
                reason=result.get("reason"),
            )
        except Exception:
            log.exception("forum_topics_sync_failed", domain_id=str(domain_id))

    async def _get_collector_for_domain(self, domain: dict):
        """Get a Telethon client for a domain: global collector or user's session from pool."""
        if self._collector:
            return self._collector
        # Fallback: try per-user collector from pool
        from agent_memory_mcp.collector import pool as _pool_mod
        if _pool_mod.collector_pool:
            uc = await _pool_mod.collector_pool.get_collector(domain["owner_id"])
            if uc:
                return uc.client
        return None

    async def _media_backfill_loop(self) -> None:
        """Fill `media` on messages stored before it existed (issue #30).

        One source at a time, through the same fetch semaphore and timeout
        as the sync, inside this process: a second process on the same
        Telegram sessions risks AUTH_KEY_DUPLICATED and a logged-out user.
        Only messages the sync already stored are touched (id <= last
        synced), so nothing skips the pipeline. Re-checks hourly for new
        sources.
        """
        from sqlalchemy import text as sa_text

        pick = sa_text("""
            SELECT * FROM domains
            WHERE is_active AND media_backfilled_at IS NULL
              AND last_synced_message_id IS NOT NULL AND last_synced_message_id > 0
              AND COALESCE(media_ingest, peer_type IN ('user', 'chat'))
            ORDER BY last_synced_at DESC NULLS LAST
            LIMIT 1
        """)
        mark = sa_text("UPDATE domains SET media_backfilled_at = now() WHERE id = :id")
        await asyncio.sleep(60)
        while self._running:
            async with async_engine.begin() as conn:
                row = (await conn.execute(pick)).mappings().first()
            if row is None:
                await asyncio.sleep(3600)
                continue
            domain = dict(row)
            filled = 0
            try:
                collector = await asyncio.wait_for(
                    self._get_collector_for_domain(domain),
                    timeout=settings.scheduler_collector_timeout,
                )
                if collector is not None:
                    if not hasattr(collector, "fetch_messages"):
                        from agent_memory_mcp.collector.client import TelegramCollector as _TC
                        wrap = _TC.__new__(_TC)
                        wrap._client = collector
                        wrap._folder_cache = None
                        wrap._folder_cache_ts = 0
                        collector = wrap
                    since = datetime.now(timezone.utc) - timedelta(days=settings.media_stt_lookback_days)
                    async with self._fetch_semaphore:
                        msgs = await self._fetch_bounded(
                            collector,
                            channel_id=domain["channel_id"],
                            since_date=since,
                            channel_username=domain.get("channel_username"),
                            peer_type=domain.get("peer_type") or "channel",
                        )
                    last = domain["last_synced_message_id"]
                    rows = [
                        {
                            "domain_id": domain["id"],
                            "telegram_msg_id": m.message_id,
                            "reply_to_msg_id": m.reply_to_msg_id,
                            "topic_id": m.topic_id,
                            "sender_id": m.sender_id,
                            "sender_name": m.sender_name,
                            "sender_username": m.sender_username,
                            "content": m.text,
                            "content_type": m.content_type,
                            "hashtags": _HASHTAG_RE.findall(m.text or "") or None,
                            "msg_date": m.date,
                            "fwd_from_id": m.fwd_from_id,
                            "fwd_from_name": m.fwd_from_name,
                            "fwd_from_username": m.fwd_from_username,
                            "fwd_date": m.fwd_date,
                            "media": m.media,
                        }
                        for m in msgs
                        if m.media and m.message_id <= last
                    ]
                    if rows:
                        await queries.bulk_insert_messages(async_engine, rows)
                    filled = len(rows)
                else:
                    log.warning("media_backfill_no_collector", domain_id=str(domain["id"]))
            except Exception as e:
                # Mark anyway: one broken source must not stall the rest.
                log.warning("media_backfill_failed", domain_id=str(domain["id"]), error=str(e))
            async with async_engine.begin() as conn:
                await conn.execute(mark, {"id": domain["id"]})
            log.info("media_backfill_done", domain_id=str(domain["id"]), media_rows=filled)
            await asyncio.sleep(5)

    async def start(self) -> None:
        self._running = True
        log.info("scheduler_started", interval=settings.scheduler_check_interval)

        # Wait for bot polling to start before doing any sync work
        await asyncio.sleep(15)

        # Recovery on startup
        try:
            await self._recover_on_startup()
            log.info("scheduler_recovery_done")
        except Exception:
            log.exception("scheduler_recovery_failed")

        if settings.visper_endpoint:
            from agent_memory_mcp.pipeline import media_stt

            async def _stt_client(row: dict):
                c = await self._get_collector_for_domain(row)
                return getattr(c, "_client", c)  # TelegramCollector or raw client

            self._media_stt_task = asyncio.create_task(
                media_stt.loop(_stt_client, lambda: self._running),
                name="media_stt",
            )
            self._media_backfill_task = asyncio.create_task(
                self._media_backfill_loop(), name="media_backfill",
            )

        log.info("scheduler_entering_loop")
        while self._running:
            try:
                domains = await queries.get_domains_for_sync(async_engine)
                started = 0
                skipped = 0
                # Respect in_flight limit — don't start new tasks if too many running
                max_new = max(0, settings.scheduler_max_concurrent - len(self._syncing_domains))
                for domain in domains:
                    if started >= max_new:
                        break
                    did = domain["id"]
                    if did in self._syncing_domains:
                        skipped += 1
                        continue
                    self._spawn_incremental(domain)
                    started += 1
                log.info(
                    "scheduler_tick",
                    eligible=len(domains),
                    started=started,
                    skipped=skipped,
                    in_flight=len(self._syncing_domains),
                )

                # Auto-classify owners with newly-ingested sources (clustering
                # batch pass — debounced to once per loop). LLM call is awaited
                # (async HTTP), so it doesn't block bot polling.
                if self._classify_pending:
                    owners = list(self._classify_pending)
                    self._classify_pending.clear()
                    from agent_memory_mcp.memory_api.service import classify_labels
                    for owner in owners:
                        try:
                            res = await classify_labels(owner)
                            log.info("auto_classify_done", owner=owner, assigned=res.get("count"))
                        except Exception:
                            log.warning("auto_classify_failed", owner=owner, exc_info=True)

                # Check digests every minute
                await self._check_digests()
            except Exception:
                log.exception("scheduler_error")
            await asyncio.sleep(settings.scheduler_check_interval)

    async def _recover_on_startup(self) -> None:
        """Recover stuck jobs and re-run pipeline for incomplete domains."""
        # 1. Mark stuck 'running' jobs as 'failed'
        recovered = await queries.recover_stuck_sync_jobs(async_engine)
        if recovered:
            log.info("recovered_stuck_jobs", count=recovered)

        # 2. Find domains that have messages but no schema (pipeline never ran)
        domains = await queries.get_domains_needing_pipeline(async_engine)

        # Push next_sync_at for all recovery domains BEFORE starting tasks
        # to prevent the scheduler loop from triggering incremental sync
        for domain in domains:
            await queries.update_domain(
                async_engine, domain["id"],
                next_sync_at=datetime.now(timezone.utc) + timedelta(hours=1),
            )

        for domain in domains:
            log.info("recovery_pipeline_needed", domain_id=str(domain["id"]))
            asyncio.create_task(
                self._run_pipeline_recovery(domain),
                name=f"recovery_{domain['id']}",
            )

    async def _run_pipeline_recovery(self, domain: dict) -> None:
        """Re-run initial pipeline for a domain from PG messages."""
        from agent_memory_mcp.pipeline.pipelines import run_initial_ingestion

        domain_id = domain["id"]
        job = await queries.create_sync_job(async_engine, domain_id, "recovery")
        try:
            await queries.update_sync_job(
                async_engine, job["id"], status="running", started_at=datetime.now(timezone.utc)
            )

            msg_rows = await queries.get_domain_messages(async_engine, domain_id)
            if not msg_rows:
                await queries.update_sync_job(
                    async_engine, job["id"], status="completed",
                    messages_processed=0, completed_at=datetime.now(timezone.utc),
                )
                return

            processed = [pg_row_to_processed(r, domain["channel_id"]) for r in msg_rows]
            stats, schema_result = await run_initial_ingestion(processed, str(domain_id))

            # Save schema
            if schema_result and schema_result.schema:
                schema = schema_result.schema
                await queries.save_channel_schema(
                    async_engine,
                    domain_id,
                    schema_json=schema.model_dump(),
                    detected_domain=schema_result.detected_domain,
                    entity_types=[et.model_dump() for et in schema.entity_types],
                    relation_types=[rt.model_dump() for rt in schema.relation_types],
                )

            await queries.update_sync_job(
                async_engine, job["id"],
                status="completed",
                messages_fetched=len(msg_rows),
                messages_filtered=stats.noise_messages,
                messages_processed=stats.clean_messages,
                entities_extracted=stats.entities_extracted,
                completed_at=datetime.now(timezone.utc),
            )

            # Restore normal sync schedule
            next_sync = datetime.now(timezone.utc) + timedelta(
                minutes=domain.get("sync_frequency_minutes", 60)
            )
            domain_update = dict(
                entity_count=stats.entities_extracted,
                relation_count=stats.relations_extracted,
                next_sync_at=next_sync,
            )
            if stats.domain_type:
                domain_update["domain_type"] = stats.domain_type
            await queries.update_domain(async_engine, domain_id, **domain_update)

            log.info(
                "pipeline_recovery_done",
                domain_id=str(domain_id),
                entities=stats.entities_extracted,
                vectors=stats.vectors_stored,
                duration=stats.duration_sec,
            )
        except Exception as exc:
            log.exception("pipeline_recovery_error", domain_id=str(domain_id))
            await queries.update_sync_job(
                async_engine, job["id"], status="failed", error_message=str(exc)[:500]
            )

    async def _run_incremental(self, domain: dict) -> None:
        """Run a sync and always release its in-flight domain slot."""
        domain_id = domain["id"]
        try:
            await self._run_incremental_inner(domain)
        finally:
            self._syncing_domains.discard(domain_id)

    async def _run_incremental_inner(self, domain: dict) -> None:
        """Run incremental sync for a domain."""
        from agent_memory_mcp.pipeline.pipelines import run_incremental_ingestion, run_initial_ingestion

        domain_id = domain["id"]
        log.info("incremental_sync_start", domain_id=str(domain_id))

        try:
            collector = await asyncio.wait_for(
                self._get_collector_for_domain(domain),
                timeout=settings.scheduler_collector_timeout,
            )
        except TimeoutError:
            log.error(
                "collector_acquire_timeout",
                domain_id=str(domain_id),
                owner_id=domain.get("owner_id"),
                timeout=settings.scheduler_collector_timeout,
            )
            await queries.update_domain(
                async_engine,
                domain_id,
                next_sync_at=datetime.now(timezone.utc)
                + timedelta(minutes=max(domain.get("sync_frequency_minutes", 60), 10)),
            )
            return
        if not collector:
            log.error("no_collector", domain_id=str(domain_id), owner_id=domain.get("owner_id"))
            await queries.update_domain(
                async_engine,
                domain_id,
                next_sync_at=datetime.now(timezone.utc)
                + timedelta(minutes=max(domain.get("sync_frequency_minutes", 60), 10)),
            )
            return

        # Determine if collector is a raw TelegramClient (from pool) or TelegramCollector
        _fetch = getattr(collector, "fetch_messages", None)
        if not _fetch:
            # It's a raw TelegramClient from _UserCollector — wrap fetch calls
            from agent_memory_mcp.collector.client import TelegramCollector as _TC
            _wrap = _TC.__new__(_TC)
            _wrap._client = collector
            _wrap._folder_cache = None
            _wrap._folder_cache_ts = 0
            _fetch = _wrap.fetch_messages
            collector = _wrap

        # Chat membership (issue #28) — throttled independently of message
        # sync, never allowed to fail the run (see _sync_participants).
        await self._sync_participants(domain, collector)

        job = await queries.create_sync_job(async_engine, domain_id, "incremental")
        try:
            await queries.update_sync_job(
                async_engine, job["id"], status="running", started_at=datetime.now(timezone.utc)
            )

            # Fetch new messages (serialized via semaphore)
            min_id = domain.get("last_synced_message_id", 0) or 0
            needs_takeout = min_id == 0 and not domain.get("last_synced_at")
            since_date = None
            if min_id == 0 and domain.get("sync_depth"):
                since_date = _depth_to_date(domain["sync_depth"])
            widened = False
            async with self._fetch_semaphore:
                msgs = await self._fetch_bounded(
                    collector,
                    channel_id=domain["channel_id"],
                    min_id=min_id,
                    since_date=since_date,
                    channel_username=domain.get("channel_username"),
                    use_takeout=needs_takeout,
                    peer_type=domain.get("peer_type") or "channel",
                )
                if not msgs and min_id == 0 and since_date is not None:
                    log.info(
                        "first_sync_empty_widening",
                        domain_id=str(domain_id),
                        sync_depth=domain.get("sync_depth"),
                    )
                    widened = True
                    msgs = await self._fetch_bounded(
                        collector,
                        channel_id=domain["channel_id"],
                        min_id=0,
                        channel_username=domain.get("channel_username"),
                        use_takeout=needs_takeout,
                        peer_type=domain.get("peer_type") or "channel",
                    )

            await queries.update_sync_job(
                async_engine, job["id"], messages_fetched=len(msgs)
            )

            pipeline_entities = 0
            pipeline_relations = 0
            pipeline_vectors = 0

            if msgs:
                # Store messages in PG (with hashtags)
                all_new_tags: set[str] = set()
                msg_rows = []
                for m in msgs:
                    tags = _HASHTAG_RE.findall(m.text or "")
                    all_new_tags.update(tags)
                    msg_rows.append({
                        "domain_id": domain_id,
                        "telegram_msg_id": m.message_id,
                        "reply_to_msg_id": m.reply_to_msg_id,
                        "topic_id": m.topic_id,
                        "sender_id": m.sender_id,
                        "sender_name": m.sender_name,
                        "sender_username": m.sender_username,
                        "content": m.text,
                        "content_type": m.content_type,
                        "hashtags": tags if tags else None,
                        "msg_date": m.date,
                        "fwd_from_id": m.fwd_from_id,
                        "fwd_from_name": m.fwd_from_name,
                        "fwd_from_username": m.fwd_from_username,
                        "fwd_date": m.fwd_date,
                        "media": m.media,
                    })
                await queries.bulk_insert_messages(async_engine, msg_rows)

                # Mark affected tag summaries as stale
                if all_new_tags:
                    try:
                        await queries.mark_hashtag_summaries_stale(
                            async_engine, domain_id, list(all_new_tags), len(msgs),
                        )
                    except Exception:
                        log.exception("mark_stale_failed", domain_id=str(domain_id))

                # Run pipeline on new messages
                processed = [telegram_to_processed(m, domain_id) for m in msgs]

                schema_row = await queries.get_active_schema(async_engine, domain_id)
                if schema_row:
                    schema = DomainSchema(**schema_row["schema_json"])
                    stats = await run_incremental_ingestion(
                        processed, str(domain_id), schema
                    )
                else:
                    # No schema yet — run full initial pipeline
                    stats, schema_result = await run_initial_ingestion(
                        processed, str(domain_id)
                    )
                    if schema_result and schema_result.schema:
                        s = schema_result.schema
                        await queries.save_channel_schema(
                            async_engine,
                            domain_id,
                            schema_json=s.model_dump(),
                            detected_domain=schema_result.detected_domain,
                            entity_types=[et.model_dump() for et in s.entity_types],
                            relation_types=[rt.model_dump() for rt in s.relation_types],
                        )

                pipeline_entities = stats.entities_extracted
                pipeline_relations = stats.relations_extracted
                pipeline_vectors = stats.vectors_stored

                # Update tag summaries (non-blocking)
                try:
                    from agent_memory_mcp.pipeline.tag_summarizer import update_tag_summaries
                    await update_tag_summaries(domain_id, async_engine)
                except Exception:
                    log.exception("tag_summaries_error", domain_id=str(domain_id))

            await queries.update_sync_job(
                async_engine,
                job["id"],
                status="completed",
                messages_processed=len(msgs),
                entities_extracted=pipeline_entities,
                completed_at=datetime.now(timezone.utc),
            )

            # Schedule next sync
            next_sync = datetime.now(timezone.utc) + timedelta(
                minutes=domain["sync_frequency_minutes"]
            )
            last_msg_id = max((m.message_id for m in msgs), default=domain.get("last_synced_message_id", 0) or 0)
            new_count = (domain.get("message_count", 0) or 0) + len(msgs)
            new_entities = (domain.get("entity_count", 0) or 0) + pipeline_entities
            new_relations = (domain.get("relation_count", 0) or 0) + pipeline_relations
            domain_update = dict(
                last_synced_message_id=last_msg_id,
                next_sync_at=next_sync,
                message_count=new_count,
                entity_count=new_entities,
                relation_count=new_relations,
            )
            if _should_mark_synced(
                has_messages=bool(msgs),
                last_msg_id=last_msg_id,
                min_id=min_id,
                widened=widened,
                since_date=since_date,
            ):
                domain_update["last_synced_at"] = datetime.now(timezone.utc)
            await queries.update_domain(async_engine, domain_id, **domain_update)

            # Real forum topic titles — throttled, never fails the run.
            await self._sync_forum_topics(
                domain, collector,
                topic_ids={m.topic_id for m in msgs if m.topic_id is not None},
            )

            # First successful sync of a new source → queue owner for auto-classify.
            if msgs and not domain.get("last_synced_at"):
                self._classify_pending.add(domain["owner_id"])
            log.info(
                "incremental_sync_done",
                domain_id=str(domain_id),
                messages=len(msgs),
                entities=pipeline_entities,
                vectors=pipeline_vectors,
            )
        except Exception as exc:
            log.exception("incremental_sync_error", domain_id=str(domain_id))
            await queries.update_sync_job(
                async_engine, job["id"], status="failed", error_message=str(exc)[:500]
            )
            # Push next_sync_at forward to avoid retry-spam on persistent errors
            backoff_minutes = max(domain.get("sync_frequency_minutes", 60), 10)
            await queries.update_domain(
                async_engine, domain_id,
                next_sync_at=datetime.now(timezone.utc) + timedelta(minutes=backoff_minutes),
            )
    async def _check_digests(self) -> None:
        """Check and run due digests for the current UTC hour."""
        if not self._bot:
            return
        current_hour = datetime.now(timezone.utc).hour
        # Only check once per hour
        if current_hour == self._last_digest_check_hour:
            return
        self._last_digest_check_hour = current_hour

        try:
            from agent_memory_mcp.db import queries_digest as dq
            from agent_memory_mcp.digest.runner import run_digest

            due_configs = await dq.get_due_digests(async_engine, current_hour)
            for config in due_configs:
                asyncio.create_task(
                    run_digest(config, async_engine, self._bot),
                    name=f"digest_{config['user_id']}",
                )
                log.info("digest_scheduled", user_id=config["user_id"], hour=current_hour)
        except Exception:
            log.exception("digest_check_error")

    def stop(self) -> None:
        self._running = False
