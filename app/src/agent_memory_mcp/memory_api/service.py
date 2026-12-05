"""Service layer — bridges Memory API routes to existing pipeline functions."""

from __future__ import annotations

from uuid import UUID

import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from agent_memory_mcp.db import queries as db_q
from agent_memory_mcp.db import queries_groups as db_g
from agent_memory_mcp.db import queries_labels as db_ql
from agent_memory_mcp.db.engine import async_engine
from agent_memory_mcp.memory_api.media import media_block, media_ingest_on
from agent_memory_mcp.models.messages import resolve_sender_label_from_row
from agent_memory_mcp.storage.embedding_client import EmbeddingClient
from agent_memory_mcp.storage.falkordb_client import FalkorDBStorage
from agent_memory_mcp.storage.milvus_client import MilvusStorage
from agent_memory_mcp.storage.reranker_client import RerankerClient

log = structlog.get_logger(__name__)


def _parse_since(since: str | None) -> "datetime | None":
    """Parse 'since' parameter: '2d', '1w', '3m', or ISO date string."""
    if not since:
        return None
    from datetime import datetime, timedelta, timezone
    since = since.strip().lower()
    now = datetime.now(timezone.utc)
    mapping = {
        "1d": timedelta(days=1), "2d": timedelta(days=2), "3d": timedelta(days=3),
        "1w": timedelta(weeks=1), "2w": timedelta(weeks=2),
        "1m": timedelta(days=30), "3m": timedelta(days=90),
    }
    if since in mapping:
        return now - mapping[since]
    # Try ISO date
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(since, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


async def search_memory(
    query: str,
    owner_id: int,
    scope: str | None = None,
    limit: int = 10,
    since: str | None = None,
) -> dict:
    """Search memory using agent pipeline. Returns answer + sources."""
    from agent_memory_mcp.db import queries_conversations as qc
    from agent_memory_mcp.pipeline.agent_orchestrator import run_agent_pipeline

    domain_ids = await _resolve_scope(owner_id, scope)
    if not domain_ids:
        return {"answer": "Нет подключённых источников. Добавь канал через агента.", "sources": []}

    # Parse time filter
    since_dt = _parse_since(since)

    # Augment query with time context for the LLM
    augmented_query = query
    if since_dt:
        from datetime import datetime, timezone
        date_str = since_dt.strftime("%Y-%m-%d")
        augmented_query = f"{query} (only messages after {date_str})"

    domain_id = domain_ids[0]

    conv = await qc.create_conversation(
        async_engine, user_id=owner_id, domain_id=domain_id,
        title=f"[api] {query[:40]}",
    )

    milvus = MilvusStorage()
    graph = FalkorDBStorage()
    embedder = EmbeddingClient()
    reranker = RerankerClient()

    try:
        answer, payload = await run_agent_pipeline(
            query=augmented_query,
            user_id=owner_id,
            conversation_id=conv["id"],
            domain_ids=domain_ids,
            engine=async_engine,
            milvus=milvus,
            graph=graph,
            embedder=embedder,
            reranker=reranker,
            since_date=since_dt,
        )
    finally:
        milvus.close()
        graph.close()
        await embedder.close()
        await reranker.close()
        await qc.delete_conversation(async_engine, conv["id"])

    # Post-filter sources by date if since is specified
    sources = []
    for s in (answer.sources or [])[:limit * 2]:  # fetch more, filter down
        src = {"msg_id": s.message_id, "url": s.url, "channel": s.channel_username}
        if since_dt and hasattr(s, "date") and s.date and s.date < since_dt:
            continue
        sources.append(src)
        if len(sources) >= limit:
            break

    result = {"answer": answer.answer, "sources": sources}
    if since:
        result["filtered_since"] = since
    return result


async def list_sources(owner_id: int) -> list[dict]:
    """List all sources (domains) for a user.

    Carries sync state explicitly (`sync_enabled`/`next_sync`): `monitoring` is
    the Observe Layer toggle, NOT a sync switch, and consumers used to read a
    `monitoring: false` on a perfectly healthy source as "synchronization is
    off". Both meanings now ship under self-explaining names.
    """
    domains = await db_q.list_domains(async_engine, owner_id)
    return [
        {
            "id": str(d["id"]),
            "channel_username": d.get("channel_username"),
            "display_name": d.get("display_name"),
            "message_count": d.get("message_count", 0),
            "sync_depth": d.get("sync_depth"),
            "last_synced": str(d["last_synced_at"]) if d.get("last_synced_at") else None,
            # --- sync (does this source keep ingesting?) ---
            "sync_enabled": bool(d.get("is_active", True)),
            "next_sync": str(d["next_sync_at"]) if d.get("next_sync_at") else None,
            "sync_frequency_minutes": d.get("sync_frequency_minutes"),
            # server-side audio transcription (issue #30)
            "media_ingest": media_ingest_on(d),
            # --- Observe Layer (does this source feed labels/workload?) ---
            # `monitoring` kept for back-compat with existing MCP consumers.
            "monitoring": bool(d.get("monitoring")),
            "observe_layer": bool(d.get("monitoring")),
        }
        for d in domains
    ]


def _clamp_sync_frequency(sync_frequency_minutes: int | None) -> int:
    """Normalize the per-source sync cadence (default 60, floor 5 minutes).

    The scheduler ticks every ~30s, so 5 min is the practical floor; very
    frequent syncing also risks Telegram flood-waits.
    """
    if not sync_frequency_minutes:
        return 60
    return max(5, int(sync_frequency_minutes))


async def add_source(
    owner_id: int,
    handle: str,
    source_type: str = "channel",
    sync_range: str = "3m",
    sync_frequency_minutes: int | None = None,
) -> dict:
    """Add a Telegram source for a user via their Telethon session.

    source_type="folder" adds ALL channels from a Telegram folder at once.
    Use list_folders() first to see available folders.

    sync_frequency_minutes controls how often the source re-syncs (default 60,
    minimum 5).
    """
    from agent_memory_mcp.collector.pool import collector_pool
    from agent_memory_mcp.config import settings

    if not collector_pool:
        return {"status": "error", "message": "Collector pool not initialized"}

    uc = await collector_pool.get_collector(owner_id)
    if not uc:
        return {
            "status": "auth_required",
            "message": f"Telegram не подключён. Авторизуйся через @{settings.bot_username}.",
            "bot_url": settings.bot_url,
        }

    freq = _clamp_sync_frequency(sync_frequency_minutes)

    # --- Folder import: add all channels from a Telegram folder ---
    if source_type == "folder":
        return await _add_folder(owner_id, uc, handle, sync_range, freq)

    # --- Dialog: a chat the user is a member of (no link/admin needed) ---
    if source_type == "dialog":
        return await _add_single_dialog(owner_id, uc, handle, sync_range, freq)

    # --- Single channel (by @username / invite link) ---
    return await _add_single_channel(owner_id, uc, handle, sync_range, freq)


async def _add_single_channel(
    owner_id: int, uc, handle: str, sync_range: str, sync_frequency_minutes: int = 60,
) -> dict:
    """Add a single channel as a source (resolved by @username / invite link)."""
    from agent_memory_mcp.collector.client import LinkIsPersonError

    try:
        info = await uc.resolve_channel(handle)
    except LinkIsPersonError as e:
        # @username of a person → their 1:1 chat, if the user has one with them
        return await _add_single_dialog(
            owner_id, uc, str(e.user_id), sync_range, sync_frequency_minutes
        )
    except ValueError as e:
        return {"status": "error", "message": str(e)}
    except Exception as e:
        log.exception("resolve_channel_failed", handle=handle, owner_id=owner_id)
        return {"status": "error", "message": f"Failed to resolve channel: {e}"}
    return await _persist_source(owner_id, info, sync_range, sync_frequency_minutes)


async def _add_single_dialog(
    owner_id: int, uc, handle: str, sync_range: str, sync_frequency_minutes: int = 60,
) -> dict:
    """Add a chat the user is a member of, by chat_id from list_dialogs().

    No @username / invite link / admin needed — resolved via the user's own
    Telethon session."""
    try:
        chat_id = int(str(handle).strip())
    except (TypeError, ValueError):
        return {"status": "error", "message": f"Invalid chat_id: {handle!r}"}
    try:
        info = await uc.resolve_dialog(chat_id)
    except ValueError as e:
        return {"status": "error", "message": str(e)}
    except Exception as e:
        log.exception("resolve_dialog_failed", chat_id=chat_id, owner_id=owner_id)
        return {"status": "error", "message": f"Failed to resolve dialog: {e}"}
    return await _persist_source(owner_id, info, sync_range, sync_frequency_minutes)


async def _persist_source(
    owner_id: int, info: dict, sync_range: str, sync_frequency_minutes: int = 60,
) -> dict:
    """Create the domain + queue first sync for an already-resolved source."""
    # Private channels have no username — fall back to title for display.
    label = f"@{info['username']}" if info.get("username") else info["title"]

    existing = await db_q.list_domains(async_engine, owner_id)
    for d in existing:
        if d["channel_id"] == info["channel_id"]:
            return {
                "status": "exists",
                "domain_id": str(d["id"]),
                "channel": label,
                "message": f"{label} already connected.",
            }

    from datetime import datetime, timezone
    domain = await db_q.create_domain(
        async_engine,
        owner_id=owner_id,
        channel_id=info["channel_id"],
        channel_username=info["username"],
        channel_name=info["title"],
        sync_depth=sync_range,
        sync_frequency_minutes=sync_frequency_minutes,
        emoji="📡",
        display_name=info["title"],
        pinned=True,
        peer_type=info.get("peer_type", "channel"),
    )
    await db_q.update_domain(
        async_engine, domain["id"],
        next_sync_at=datetime.now(timezone.utc),
    )

    return {
        "status": "queued",
        "domain_id": str(domain["id"]),
        "channel": label,
        "title": info["title"],
        "sync_range": sync_range,
        "message": f"✅ {label} добавлен. Синхронизация начнётся в течение 30 секунд.",
    }


async def _add_folder(
    owner_id: int, uc, folder_name: str, sync_range: str, sync_frequency_minutes: int = 60,
) -> dict:
    """Add all channels from a Telegram folder."""
    from datetime import datetime, timezone
    from agent_memory_mcp.db import queries_groups as gq

    folders = await uc.get_folders()
    if not folders:
        return {"status": "error", "message": "No folders found. Make sure you have Telegram folders set up."}

    # Find folder by name (case-insensitive) or ID
    folder = None
    for f in folders:
        if f["title"].lower() == folder_name.lower():
            folder = f
            break
        if str(f["id"]) == folder_name:
            folder = f
            break

    if not folder:
        available = ", ".join(f["title"] for f in folders)
        return {
            "status": "error",
            "message": f"Folder '{folder_name}' not found. Available: {available}",
        }

    all_peers = folder["peers"]
    peers = [p for p in all_peers if p.get("supported", True)]
    unsupported = len(all_peers) - len(peers)
    if not peers:
        msg = f"Folder '{folder['title']}' has no ingestable chats."
        if unsupported:
            msg += f" ({unsupported} unsupported.)"
        return {"status": "error", "message": msg}

    # Reuse the existing group for this TG folder if it was imported before, so a
    # re-import just adds the newly-added chats instead of duplicating the group.
    group = None
    for g in await gq.list_groups(async_engine, owner_id):
        if g.get("tg_folder_id") == folder["id"]:
            group = g
            break
    if group is None:
        group = await gq.create_group(
            async_engine,
            owner_id=owner_id,
            name=folder["title"],
            emoji="📁",
            tg_folder_id=folder["id"],
            sync_depth=sync_range,
        )

    # A per-folder frequency (set on the group) wins over the call argument;
    # NULL on the group = use the argument. Same floor as every other source.
    if group.get("sync_frequency_minutes"):
        sync_frequency_minutes = group["sync_frequency_minutes"]
    sync_frequency_minutes = _clamp_sync_frequency(sync_frequency_minutes)

    # Add each channel
    existing = await db_q.list_domains(async_engine, owner_id)
    existing_cids = {d["channel_id"]: d["id"] for d in existing}

    added = []
    skipped = []
    domain_ids = []

    for peer in peers:
        cid = peer["channel_id"]
        if cid in existing_cids:
            skipped.append(f"@{peer['username']}" if peer.get("username") else peer["title"])
            domain_ids.append(existing_cids[cid])
            continue

        domain = await db_q.create_domain(
            async_engine,
            owner_id=owner_id,
            channel_id=cid,
            channel_username=peer.get("username", ""),
            channel_name=peer["title"],
            sync_depth=sync_range,
            sync_frequency_minutes=sync_frequency_minutes,
            emoji="📁",
            display_name=peer["title"],
            pinned=False,
            peer_type=peer.get("peer_type", "channel"),
        )
        await db_q.update_domain(
            async_engine, domain["id"],
            next_sync_at=datetime.now(timezone.utc),
        )
        added.append(f"@{peer['username']}" if peer.get("username") else peer["title"])
        domain_ids.append(domain["id"])

    # Link all domains to group
    await gq.add_domains_to_group(async_engine, group["id"], domain_ids)

    return {
        "status": "queued",
        "folder": folder["title"],
        "group_id": str(group["id"]),
        "added": added,
        "skipped": skipped,
        "total_channels": len(peers),
        "sync_range": sync_range,
        "message": f"✅ Папка '{folder['title']}' — добавлено {len(added)} каналов, пропущено {len(skipped)} (уже были).",
    }


async def list_folders(owner_id: int) -> list[dict]:
    """List user's Telegram folders with channel counts."""
    from agent_memory_mcp.collector.pool import collector_pool

    if not collector_pool:
        return []

    uc = await collector_pool.get_collector(owner_id)
    if not uc:
        return []

    folders = await uc.get_folders()
    return [
        {
            "id": f["id"],
            "title": f["title"],
            "channel_count": len(f["peers"]),
            "channels": [
                f"@{p['username']}" if p.get("username") else p["title"]
                for p in f["peers"]
            ],
            "peers": [
                {
                    "chat_id": p.get("chat_id") or p.get("channel_id"),
                    "title": p["title"],
                    "username": p.get("username", ""),
                    "type": p.get("type", "channel"),
                    "supported": p.get("supported", True),
                }
                for p in f["peers"]
            ],
        }
        for f in folders
    ]


async def check_telegram_auth(owner_id: int) -> dict:
    """Check if user has an active Telegram session."""
    from agent_memory_mcp.collector.pool import collector_pool
    if not collector_pool:
        return {"connected": False, "message": "Service not ready"}
    return await collector_pool.check_auth(owner_id)


async def sync_status(owner_id: int) -> dict:
    """Get sync status for all user's sources."""
    from sqlalchemy import text as sa_text

    domains_list = await db_q.list_domains(async_engine, owner_id)
    if not domains_list:
        return {"sources": [], "message": "No sources connected."}

    sources = []
    for d in domains_list:
        # Get latest sync job for this domain
        async with async_engine.begin() as conn:
            row = await conn.execute(
                sa_text("""
                    SELECT status, messages_fetched, messages_processed, messages_total,
                           error_message, started_at, completed_at
                    FROM sync_jobs WHERE domain_id = :did
                    ORDER BY created_at DESC LIMIT 1
                """),
                {"did": d["id"]},
            )
            job = row.mappings().first()

        source_info = {
            "domain_id": str(d["id"]),
            "channel": f"@{d.get('channel_username', '')}",
            "display_name": d.get("display_name"),
            "message_count": d.get("message_count", 0),
            "is_active": d.get("is_active", True),
            "last_synced": str(d["last_synced_at"]) if d.get("last_synced_at") else None,
            "next_sync": str(d["next_sync_at"]) if d.get("next_sync_at") else None,
        }

        if job:
            source_info["sync_job"] = {
                "status": job["status"],
                "messages_fetched": job["messages_fetched"],
                "messages_processed": job["messages_processed"],
                "messages_total": job["messages_total"],
                "error": job["error_message"],
                "started_at": str(job["started_at"]) if job["started_at"] else None,
                "completed_at": str(job["completed_at"]) if job["completed_at"] else None,
            }
        else:
            source_info["sync_job"] = {"status": "pending", "message": "Waiting for scheduler pickup"}

        sources.append(source_info)

    return {"sources": sources, "count": len(sources)}


def _split_emoji(header: str) -> tuple[str, str]:
    """Split a topic header like "🔧 Инструменты" into (emoji, label)."""
    header = header.strip()
    if header and ord(header[0]) >= 0x2190:  # emoji / symbol range
        return header[0], header[1:].strip()
    return "", header


def _structure_digest(digest_text: str, msgid_to_meta: dict) -> tuple[list, list, str]:
    """Parse REDUCE digest text into structured topics + resolved links, and
    re-render clean markdown.

    Input format (from REDUCE_DIGEST_SYSTEM):
        **🔧 Инструменты**
        • factual bullet [msg_id: 123]
        ...
        *Дайджест на основе анализа N постов*

    Returns (topics, links, markdown) where each bullet carries
    telegram_msg_ids, source_message_ids (internal UUIDs) and links; bullets
    whose message has no resolvable link get an explicit "url unavailable" note.
    """
    import re
    from agent_memory_mcp.utils.links import make_tme_link

    header_re = re.compile(r"^\*\*(.+?)\*\*\s*$")
    msgid_re = re.compile(r"\[msg_id:\s*(\d+)\]")

    topics: list[dict] = []
    links: list[dict] = []
    md_lines: list[str] = []
    current: dict | None = None

    for raw in digest_text.splitlines():
        stripped = raw.strip()
        if not stripped:
            md_lines.append("")
            continue

        hm = header_re.match(stripped)
        if hm:
            emoji, label = _split_emoji(hm.group(1).strip())
            current = {"emoji": emoji, "label": label, "bullets": []}
            topics.append(current)
            md_lines.append(f"**{hm.group(1).strip()}**")
            continue

        is_bullet = stripped.startswith("•") or (
            stripped.startswith(("-", "*")) and msgid_re.search(stripped)
        )
        if is_bullet:
            text = msgid_re.sub("", stripped).lstrip("•-* ").strip()
            msg_ids = [int(x) for x in msgid_re.findall(stripped)]
            bullet = {
                "text": text,
                "telegram_msg_ids": msg_ids,
                "source_message_ids": [],
                "links": [],
            }
            link_strs: list[str] = []
            for mid in msg_ids:
                meta = msgid_to_meta.get(mid)
                url = ""
                if meta:
                    if meta.get("id"):
                        bullet["source_message_ids"].append(meta["id"])
                    url = make_tme_link(
                        meta.get("username"), mid,
                        meta.get("topic_id"), meta.get("channel_id"),
                    )
                if url:
                    bullet["links"].append({"msg_id": mid, "url": url})
                    links.append({"msg_id": mid, "url": url})
                    # Clickable markdown arrow — renders as a small → linking to
                    # the post, no raw URL/number shown.
                    link_strs.append(f"[→]({url})")
                else:
                    bullet["links"].append(
                        {"msg_id": mid, "url": None, "note": "private chat, url unavailable"}
                    )
                    link_strs.append(f"(source: private chat, msg_id: {mid}, url unavailable)")
            if current is None:
                current = {"emoji": "", "label": "", "bullets": []}
                topics.append(current)
            current["bullets"].append(bullet)
            suffix = (" " + " ".join(link_strs)) if link_strs else ""
            md_lines.append(f"• {text}{suffix}")
            continue

        # Footer / freeform line (e.g. "*Дайджест на основе анализа N постов*")
        md_lines.append(stripped)

    markdown = "\n".join(md_lines).strip()
    return topics, links, markdown


async def get_digest(
    owner_id: int, scope: str, period: str = "7d", focus: str | None = None,
) -> dict:
    """Generate a digest via map-reduce clustering.

    focus: optional free-text instruction steering what to extract (e.g.
    "deadlines, decisions, open questions"). None = default news policy.
    """
    from datetime import datetime, timedelta, timezone
    from agent_memory_mcp.digest.clustering import cluster_messages, deduplicate, embed_messages
    from agent_memory_mcp.llm.client import llm_call, llm_call_json
    from agent_memory_mcp.llm.digest_prompts import (
        CLUSTER_LABEL_PROMPT, MAP_DIGEST_SYSTEM, REDUCE_DIGEST_SYSTEM, build_focus_block,
    )
    from agent_memory_mcp.storage.embedding_client import EmbeddingClient

    focus_block = build_focus_block(focus)

    domain_ids = await _resolve_scope(owner_id, scope)
    if not domain_ids:
        return {"digest": "No sources connected.", "period": period}

    # Parse period
    period_days = {"1d": 1, "3d": 3, "7d": 7, "14d": 14, "30d": 30}.get(period, 7)
    since = datetime.now(timezone.utc) - timedelta(days=period_days)

    messages = await db_q.get_messages_since(async_engine, domain_ids, since, limit=200)
    if not messages:
        return {"digest": "No messages found for this period.", "period": period, "message_count": 0}

    # Build domain_id → {username, channel_id} maps for links (channel_id is
    # needed for private channels that have no public username).
    domain_username_map: dict[str, str] = {}
    domain_channel_map: dict[str, int] = {}
    for did in domain_ids:
        d = await db_q.get_domain(async_engine, did)
        if not d:
            continue
        if d.get("channel_username"):
            domain_username_map[str(d["id"])] = d["channel_username"]
        if d.get("channel_id"):
            domain_channel_map[str(d["id"])] = d["channel_id"]

    # Embed → deduplicate → cluster
    embedder = EmbeddingClient()
    try:
        messages, embeddings = await embed_messages(messages, embedder)
        messages, embeddings = deduplicate(messages, embeddings)
        clusters = cluster_messages(messages, embeddings)
    except Exception:
        log.warning("digest_pipeline_failed", exc_info=True)
        clusters = []
    finally:
        await embedder.close()

    if not clusters:
        return {"digest": "Not enough messages to generate digest.", "period": period}

    # Map phase: summarize each cluster (same format as runner.py). Clusters are
    # independent, so fan the LLM calls out concurrently instead of awaiting them
    # one-by-one — this is what kept 30d digests over the timeout.
    import asyncio

    async def _summarize_cluster(cluster) -> str | None:
        cluster_label = f"{getattr(cluster, 'emoji', '📌')} {getattr(cluster, 'label', 'Разное')}"
        posts_text = "\n\n---\n\n".join(
            f"[Пост] channel=@{domain_username_map.get(str(m.get('domain_id', '')), '?')} "
            f"msg_id={m.get('telegram_msg_id', 0)}\n"
            f"{(m.get('content') or '')[:1500]}"
            for m in cluster.messages[:20]
        )
        try:
            return await llm_call(
                model="tier1/extraction",
                messages=[
                    {"role": "system", "content": MAP_DIGEST_SYSTEM.format(
                        cluster_label=cluster_label, focus_block=focus_block, posts=posts_text,
                    )},
                    {"role": "user", "content": posts_text},
                ],
                temperature=0.2,
                max_tokens=1000,
            )
        except Exception:
            log.warning("digest_map_failed", exc_info=True)
            return None

    map_results = await asyncio.gather(
        *(_summarize_cluster(c) for c in clusters[:10]),  # max 10 clusters
    )
    summaries = [s for s in map_results if s]

    if not summaries:
        return {"digest": "Failed to generate digest.", "period": period}

    # Reduce phase: combine summaries
    combined = "\n\n---\n\n".join(summaries)
    reduce_prompt = REDUCE_DIGEST_SYSTEM.format(total_posts=len(messages))
    try:
        digest_text = await llm_call(
            model="tier3/answer",
            messages=[
                {"role": "system", "content": reduce_prompt},
                {"role": "user", "content": combined},
            ],
            temperature=0.3,
            max_tokens=2000,
        )
    except Exception:
        digest_text = "\n\n".join(summaries)

    # Build telegram_msg_id → message meta for link resolution.
    msgid_to_meta: dict[int, dict] = {}
    for m in messages:
        mid = m.get("telegram_msg_id", 0)
        if not mid:
            continue
        did = str(m.get("domain_id", ""))
        msgid_to_meta[mid] = {
            "id": str(m.get("id", "")),
            "domain_id": did,
            "channel_id": domain_channel_map.get(did),
            "username": domain_username_map.get(did),
            "topic_id": m.get("topic_id"),
        }

    topics, links, markdown = _structure_digest(digest_text, msgid_to_meta)

    return {
        "digest": markdown,
        "topics": topics,
        "links": links,
        "period": period,
        "message_count": len(messages),
        "cluster_count": len(clusters),
    }


async def set_digest_schedule(
    owner_id: int,
    frequency_hours: int,
    scope: str = "all",
    send_hour_utc: int = 8,
    focus: str | None = None,
) -> dict:
    """Create/update the user's scheduled digest cadence.

    frequency_hours: how often to send (minimum 1; the scheduler ticks hourly).
      For < 24 it fires on any hourly tick; for >= 24 it fires at send_hour_utc.
    scope: "all", "@username", "folder:Name", or a domain UUID.
    focus: optional free-text extraction focus (e.g. "deadlines, decisions,
      open questions"). None keeps the default news-oriented policy.
    """
    from uuid import UUID as _UUID
    from agent_memory_mcp.db import queries_digest as dq
    from agent_memory_mcp.db import queries_groups as gq

    freq = max(1, int(frequency_hours))
    hour = min(23, max(0, int(send_hour_utc)))

    # Resolve scope → (scope_type, scope_id) understood by the digest runner.
    scope_type, scope_id = "all", None
    s = (scope or "all").strip()
    if s and s.lower() != "all":
        if s.lower().startswith("folder:"):
            name = s[7:].strip()
            for g in await gq.list_groups(async_engine, owner_id):
                if g["name"].lower() == name.lower():
                    scope_type, scope_id = "group", g["id"]
                    break
            else:
                raise ScopeNotFound(scope, [g["name"] for g in await gq.list_groups(async_engine, owner_id)])
        else:
            # @username or domain UUID → single domain
            domains = await db_q.list_domains(async_engine, owner_id)
            handle = s.lstrip("@").lower()
            match = None
            for d in domains:
                if str(d["id"]) == s or (d.get("channel_username") or "").lower() == handle:
                    match = d
                    break
            if not match:
                raise ScopeNotFound(scope, [f"@{d['channel_username']}" for d in domains if d.get("channel_username")])
            scope_type, scope_id = "domain", match["id"]

    config = await dq.create_digest_config(
        async_engine,
        user_id=owner_id,
        scope_type=scope_type,
        scope_id=scope_id,
        send_hour_utc=hour,
        frequency_hours=freq,
        focus=(focus.strip() if focus and focus.strip() else None),
    )
    return {
        "status": "ok",
        "config_id": str(config["id"]),
        "scope": scope,
        "frequency_hours": freq,
        "send_hour_utc": hour,
        "focus": config.get("focus"),
        "message": f"Digest scheduled every {freq}h (scope: {scope}).",
    }


async def get_decisions(owner_id: int, scope: str, topic: str | None = None) -> dict:
    """Extract decisions, action items, and open questions from memory."""
    from agent_memory_mcp.decision_pipeline.extractor import extract_decisions

    domain_ids = await _resolve_scope(owner_id, scope)
    if not domain_ids:
        return {"decisions": [], "topic": topic, "message": "No sources connected."}

    items = await extract_decisions(
        engine=async_engine,
        domain_ids=domain_ids,
        topic=topic,
        period_days=30,
    )

    # Group by type
    decisions = [i for i in items if i["type"] == "decision"]
    actions = [i for i in items if i["type"] == "action_item"]
    questions = [i for i in items if i["type"] == "open_question"]

    return {
        "decisions": decisions,
        "action_items": actions,
        "open_questions": questions,
        "total": len(items),
        "topic": topic,
    }


async def get_agent_context(owner_id: int, task: str, scope: str) -> dict:
    """Build a full context package for an agent task.

    Combines search + decisions + digest into one package.
    """
    domain_ids = await _resolve_scope(owner_id, scope)
    if not domain_ids:
        return {"context": "No sources connected.", "task": task}

    # Each component is LLM-heavy and was previously unbounded — a slow decisions
    # extraction or agent loop would blow the MCP client's 120s budget and fail
    # the whole call. Bound each independently and degrade: a component that times
    # out reports the timeout instead of killing the package.
    import asyncio

    async def _bounded(coro, timeout: float, label: str):
        try:
            return await asyncio.wait_for(coro, timeout=timeout)
        except asyncio.TimeoutError:
            log.warning("agent_context_component_timeout", component=label)
            return {"error": "timeout", "component": label}
        except Exception as exc:
            log.warning("agent_context_component_failed", component=label, exc_info=True)
            return {"error": str(exc), "component": label}

    search_result, decisions_result, recent_result = await asyncio.gather(
        _bounded(search_memory(query=task, owner_id=owner_id, scope=scope, limit=5), 70, "search"),
        _bounded(get_decisions(owner_id=owner_id, scope=scope), 40, "decisions"),
        # Cheap LLM-free raw window so the package always carries real messages
        # even if the heavy components degrade.
        _bounded(fetch_messages(owner_id=owner_id, scope=scope, since="7d", limit=30), 20, "recent"),
    )

    return {
        "task": task,
        "search": search_result,
        "decisions": decisions_result,
        "recent_messages": recent_result,
        "source_count": len(domain_ids),
    }


async def fetch_messages(
    owner_id: int,
    scope: str,
    sender: str | None = None,
    topic_id: int | None = None,
    since: str | None = None,
    until: str | None = None,
    cursor: str | None = None,
    limit: int = 200,
) -> dict:
    """Raw messages by author / topic / time window, keyset-paginated.

    LLM-free: a single indexed DB query, not the embedding/clustering/agent
    pipeline. This is the tool for "give me everything <person> wrote" or
    "everything in <topic>" — page through with the returned ``next_cursor``
    until it is null.
    """
    from agent_memory_mcp.utils.links import make_tme_link

    domain_ids = await _resolve_scope(owner_id, scope)
    if not domain_ids:
        return {"messages": [], "next_cursor": None, "message": "No sources connected."}

    since_dt = _parse_since(since)
    until_dt = _parse_since(until)
    after_date, after_id = _decode_cursor(cursor)
    limit = max(1, min(int(limit or 200), 1000))

    rows = await db_q.get_messages_filtered(
        async_engine, domain_ids,
        since=since_dt, until=until_dt,
        sender=sender, topic_id=topic_id,
        after_date=after_date, after_id=after_id,
        limit=limit,
    )

    # domain_id → (username, channel_id) for link building
    dmap: dict = {}
    for did in domain_ids:
        d = await db_q.get_domain(async_engine, did)
        if d:
            dmap[d["id"]] = (d.get("channel_username"), d.get("channel_id"))

    titles = await _topic_titles_for_rows(
        rows, {did: cid for did, (_u, cid) in dmap.items()},
    )

    out = []
    for r in rows:
        username, channel_id = dmap.get(r["domain_id"], (None, None))
        url = make_tme_link(
            username, r.get("telegram_msg_id"), r.get("topic_id"), channel_id,
        )
        out.append({
            "id": str(r["id"]),
            "content": r.get("content", ""),
            "sender": resolve_sender_label_from_row(r),
            "sender_username": r.get("sender_username"),
            "date": str(r["msg_date"]) if r.get("msg_date") else None,
            "topic_id": r.get("topic_id"),
            "topic_name": titles.get((channel_id, r.get("topic_id"))),
            "telegram_msg_id": r.get("telegram_msg_id"),
            "reply_to_msg_id": r.get("reply_to_msg_id"),
            "channel_id": channel_id,
            "url": url or None,
            "media": media_block(r),
        })

    next_cursor = None
    if rows and len(rows) == limit:
        last = rows[-1]
        next_cursor = _encode_cursor(last["msg_date"], last["id"])

    return {
        "messages": out,
        "count": len(out),
        "next_cursor": next_cursor,
        "filters": {"sender": sender, "topic_id": topic_id, "since": since, "until": until},
    }


async def _topic_titles_for_rows(
    rows: list[dict], domain_channel: dict,
) -> dict[tuple[int, int], str]:
    """Real forum topic titles for the chats these message rows come from.

    ``domain_channel`` maps domain_id → bare channel_id. Only chats that have a
    topic_id among ``rows`` are looked up. Titles are an enrichment: a lookup
    failure yields ``{}`` (→ ``topic_name: null``), never a failed request.
    """
    channel_ids = {
        domain_channel.get(r.get("domain_id"))
        for r in rows
        if r.get("topic_id") is not None
    }
    channel_ids.discard(None)
    if not channel_ids:
        return {}
    try:
        return await db_q.get_topic_titles(async_engine, sorted(channel_ids))
    except Exception:
        log.warning("topic_titles_lookup_failed", exc_info=True)
        return {}


async def list_topics(owner_id: int, scope: str | None = None) -> dict:
    """List supergroup forum topics so an agent can pick a ``topic_id`` to filter by.

    ``name`` is the real Telegram topic title when collected
    (``name_source="telegram"``); otherwise the legacy fallback — the text of
    the topic's root message, which for most real topics is just the first
    reply (``name_source="first_message"``) — or null (``name_source=null``).
    """
    domain_ids = await _resolve_scope(owner_id, scope)
    if not domain_ids:
        return {"topics": [], "message": "No sources connected."}

    dmap: dict = {}
    for did in domain_ids:
        d = await db_q.get_domain(async_engine, did)
        if d:
            dmap[d["id"]] = (d.get("channel_username"), d.get("channel_id"))

    rows = await db_q.get_topics(async_engine, domain_ids)
    topics = []
    for r in rows:
        username, channel_id = dmap.get(r["domain_id"], (None, None))
        title = (r.get("topic_title") or "").strip()
        if title:
            name, name_source = title, "telegram"
        else:
            fallback = (r.get("topic_name") or "").strip().replace("\n", " ")[:80]
            name, name_source = (fallback or None), ("first_message" if fallback else None)
        topics.append({
            "topic_id": r["topic_id"],
            "name": name,
            "name_source": name_source,
            "message_count": r.get("message_count", 0),
            "channel": (f"@{username}" if username else None),
            "channel_id": channel_id,
            "first_date": str(r["first_date"]) if r.get("first_date") else None,
            "last_date": str(r["last_date"]) if r.get("last_date") else None,
        })
    return {"topics": topics, "count": len(topics)}


def _participant_source_label(d: dict) -> str:
    return f"@{d['channel_username']}" if d.get("channel_username") else (
        d.get("display_name") or d.get("channel_name") or str(d.get("id"))
    )


async def list_participants(owner_id: int, scope: str | None = None) -> dict:
    """Full chat membership in scope — everyone in the chat, not just authors.

    Separate tool from list_sources/fetch_messages on purpose (issue #28):
    unique authors derived from messages miss anyone who never wrote, and
    have no @ники for anyone who didn't post recently. This reads the
    ``chat_participants`` snapshot collected by the scheduler via Telethon's
    iter_participants, deduplicated across every chat in scope.

    CRITICAL: a source where membership could not be enumerated (broadcast
    channel without admin rights, FloodWait, a 1:1 dialog, privacy) is never
    folded into an empty result — it's listed under ``unavailable_sources``
    with the actual reason, so an agent can say "нужны права администратора"
    instead of "участников нет" (see issue #28 postmortem).
    """
    domain_ids = await _resolve_scope(owner_id, scope)
    if not domain_ids:
        return {"participants": [], "count": 0, "unavailable_sources": []}

    people: dict[int, dict] = {}
    unavailable: list[dict] = []
    for did in domain_ids:
        d = await db_q.get_domain(async_engine, did)
        if not d:
            continue
        label = _participant_source_label(d)
        status = d.get("participants_sync_status")

        if status is None:
            unavailable.append({
                "source": label,
                "status": "not_yet_synced",
                "reason": "состав ещё не собирался (соберётся при следующей синхронизации)",
            })
            continue
        if status != "ok":
            unavailable.append({
                "source": label,
                "status": status,
                "reason": d.get("participants_sync_error"),
            })
            continue

        rows = await db_q.list_participants(async_engine, did)
        for r in rows:
            uid = r["user_id"]
            entry = people.get(uid)
            if entry is None:
                entry = {
                    "user_id": uid,
                    "username": r.get("username"),
                    "first_name": r.get("first_name"),
                    "last_name": r.get("last_name"),
                    "is_bot": bool(r.get("is_bot")),
                    "channels": [],
                }
                people[uid] = entry
            # A person can lack a username in one chat's cached row and have
            # one in another — keep whichever is populated.
            if not entry.get("username") and r.get("username"):
                entry["username"] = r.get("username")
            entry["channels"].append(label)

    participants = sorted(
        people.values(),
        key=lambda p: (p.get("username") or "￿", p.get("first_name") or ""),
    )
    return {
        "participants": participants,
        "count": len(participants),
        "unavailable_sources": unavailable,
    }


class ScopeNotFound(Exception):
    """Raised when a named scope (folder/channel) cannot be resolved."""

    def __init__(self, scope: str, available: list[str] | None = None):
        self.scope = scope
        self.available = available or []
        super().__init__(f"Scope not found: {scope}")


def _encode_cursor(msg_date, msg_id) -> str:
    return f"{msg_date.isoformat()}|{msg_id}"


def _decode_cursor(cursor: str | None):
    """Decode an opaque (msg_date, id) keyset cursor. Bad cursors → start over."""
    if not cursor:
        return None, None
    from datetime import datetime
    try:
        date_str, id_str = cursor.rsplit("|", 1)
        return datetime.fromisoformat(date_str), UUID(id_str)
    except (ValueError, TypeError):
        return None, None


def _label_fields(lbl: dict | None) -> dict:
    """Per-event classification fields from a chat's single label (project=work
    or personal=non-work); all null when the chat is unlabelled."""
    is_project = bool(lbl) and lbl["type"] == "project"
    return {
        "is_work": (lbl["type"] == "project") if lbl else None,
        "project_id": lbl["label_id"] if is_project else None,
        "project_name": lbl["name"] if is_project else None,
        "category": lbl["name"] if lbl and not is_project else None,
        "label_confidence": lbl["confidence"] if lbl else None,
    }


async def get_activity(
    owner_id: int,
    since,
    until=None,
    scope: str | None = None,
    cursor: str | None = None,
    limit: int = 1000,
) -> dict:
    """Raw communication-activity events (metadata only) for the cross-source
    workload resolver.

    No message content ever leaves the service — only timing, direction, length,
    and identifiers. ``direction`` is derived: a message authored by the account
    owner is ``out``, everything else ``in``. ``read_at`` / ``project_id`` /
    ``task_id`` / ``label_confidence`` are part of the stable contract but stay
    ``null`` until the read-listener (A3) and label classifier (A2) land.
    """
    domain_ids = await _resolve_scope(owner_id, scope)
    if not domain_ids:
        return {"events": [], "next_cursor": None}

    domains_list = await db_q.list_domains(async_engine, owner_id)
    dmap = {
        d["id"]: {
            "chat_id": d.get("channel_id"),
            "title": (
                d.get("display_name")
                or d.get("channel_name")
                or d.get("channel_username")
            ),
            # Для пруф-ссылок у потребителей: t.me/<username> для публичных,
            # t.me/c/<id> для приватных каналов/супергрупп, tg://user для личек.
            "username": d.get("channel_username"),
            "peer_type": d.get("peer_type"),
        }
        for d in domains_list
    }
    # Источники без флага monitoring не отдают классификацию в workload:
    # события идут (личное/коммуникации считаются), но без project-полей.
    monitored_ids = {d["id"] for d in domains_list if d.get("monitoring")}

    # Chat → classification label (work project or personal category), per event.
    label_map = await db_ql.get_domain_label_map(async_engine, domain_ids)

    after_date, after_id = _decode_cursor(cursor)
    rows = await db_q.get_activity_events(
        async_engine, domain_ids, since, until, after_date, after_id, limit
    )
    titles = await _topic_titles_for_rows(
        rows, {did: m.get("chat_id") for did, m in dmap.items()},
    )

    events = []
    for r in rows:
        meta = dmap.get(r["domain_id"], {})
        lbl = label_map.get(r["domain_id"]) if r["domain_id"] in monitored_ids else None
        sender_id = r.get("sender_id")
        events.append(
            {
                "msg_uuid": str(r["id"]),
                "domain_id": str(r["domain_id"]),
                "chat_id": meta.get("chat_id"),
                "chat_title": meta.get("title"),
                "chat_username": meta.get("username"),
                "chat_peer_type": meta.get("peer_type"),
                "ts": r["msg_date"].isoformat() if r.get("msg_date") else None,
                "direction": "out" if sender_id is not None and sender_id == owner_id else "in",
                "char_len": int(r["char_len"] or 0),
                "content_type": r.get("content_type"),
                "reply_to_msg_id": r.get("reply_to_msg_id"),
                "topic_id": r.get("topic_id"),
                "topic_name": titles.get((meta.get("chat_id"), r.get("topic_id"))),
                "thread_id": str(r["thread_id"]) if r.get("thread_id") else None,
                "telegram_msg_id": r.get("telegram_msg_id"),
                # Classification from the chat classifier: every chat is labelled
                # either as a work project (is_work) or a personal category.
                **_label_fields(lbl),
                "task_id": None,
                "read_at": r["read_at"].isoformat() if r.get("read_at") else None,
            }
        )

    next_cursor = None
    if rows and len(rows) == limit:
        last = rows[-1]
        next_cursor = _encode_cursor(last["msg_date"], last["id"])
    return {"events": events, "next_cursor": next_cursor}


async def list_dialogs(owner_id: int, limit: int = 300) -> dict:
    """List the user's Telegram chats so they can add member-only ones by id."""
    from agent_memory_mcp.collector.pool import collector_pool
    from agent_memory_mcp.config import settings
    if not collector_pool:
        return {"status": "error", "message": "Collector pool not initialized"}
    uc = await collector_pool.get_collector(owner_id)
    if not uc:
        return {
            "status": "auth_required",
            "message": f"Telegram не подключён. Авторизуйся через @{settings.bot_username}.",
        }
    dialogs = await uc.list_dialogs(limit)
    return {"dialogs": dialogs, "count": len(dialogs)}


async def classify_labels(owner_id: int) -> dict:
    """Run the chat→project classifier for the owner and persist labels."""
    from agent_memory_mcp.pipeline.label_classifier import classify_owner_chats
    return await classify_owner_chats(owner_id)


async def list_labels(
    owner_id: int, type_: str | None = None, include_unmonitored: bool = False
) -> dict:
    """List the owner's labels (optionally filtered by type).

    project-лейблы отдаются только с помеченных (monitoring=true) источников —
    это единственный потребительский срез для observe-layer, и фильтр держит
    его чистым от авто-классифицированных чатов-«проектов».
    include_unmonitored=True возвращает все (нужно потребителю, чтобы отличать
    «удалённый» проект от «немониторимого» при прунинге своих реестров)."""
    is_project = type_ == "project"
    rows = await db_ql.list_labels(
        async_engine, owner_id, type_,
        monitored_only=(is_project and not include_unmonitored),
        # Прунинг-срез: «жив» = привязан хотя бы к одному существующему
        # источнику; удалённая папка отвязывает лейбл.
        linked_only=(is_project and include_unmonitored),
    )
    labels = [
        {
            "id": str(r["id"]),
            "type": r["type"],
            "name": r["name"],
            "aliases": r.get("aliases"),
        }
        for r in rows
    ]
    return {"labels": labels, "count": len(labels)}


async def list_active_users() -> dict:
    """Users with an active Telegram session — the tg_ids the cross-source
    workload resolver fetches per-user activity for."""
    tg_ids = await db_q.list_active_telegram_sessions(async_engine)
    return {"users": [{"telegram_id": t} for t in tg_ids]}


async def _resolve_scope(owner_id: int, scope: str | None) -> list[UUID]:
    """Resolve a scope string to domain IDs for the owner.

    Supported formats:
      - None / "" / "all" → all domains
      - "@username" → single channel
      - "folder:Name" → all channels in a named group/folder
      - UUID string → single domain by ID

    Raises ScopeNotFound if an explicit scope (folder: or @channel) doesn't match.
    """
    domains = await db_q.list_domains(async_engine, owner_id)
    if not domains:
        return []

    if not scope or scope.strip().lower() == "all":
        return [d["id"] for d in domains]

    # folder:Name → resolve via domain_groups
    if scope.lower().startswith("folder:"):
        folder_name = scope[7:].strip()
        from agent_memory_mcp.db import queries_groups as gq
        groups = await gq.list_groups(async_engine, owner_id)
        for g in groups:
            if g["name"].lower() == folder_name.lower():
                members = await gq.get_group_domains(async_engine, g["id"])
                if members:
                    return [m["id"] for m in members]
        available = [g["name"] for g in groups]
        raise ScopeNotFound(scope, available)

    # @username → single channel
    for d in domains:
        username = d.get("channel_username", "")
        if scope.lstrip("@").lower() == username.lower():
            return [d["id"]]

    # UUID → single domain, only one of the caller's own (a bare UUID used
    # to resolve any user's source — cross-tenant read via every scoped tool).
    try:
        uid = UUID(scope)
    except ValueError:
        uid = None
    if uid is not None and uid in {d["id"] for d in domains}:
        return [uid]

    # Nothing matched — raise with available options
    available_channels = [f"@{d['channel_username']}" for d in domains if d.get("channel_username")]
    from agent_memory_mcp.db import queries_groups as gq
    groups = await gq.list_groups(async_engine, owner_id)
    available_folders = [f"folder:{g['name']}" for g in groups]
    raise ScopeNotFound(scope, available_folders + available_channels)
