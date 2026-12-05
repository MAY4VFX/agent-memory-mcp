"""Speech-to-text for voice notes, round videos, audio and video (issue #30, step 2).

Runs beside the sync, not inside it: the sync stores messages as before
(with `media` metadata), and this loop picks untranscribed audio from the
database, downloads it through the owner's Telegram session, sends it to
Visper (our self-hosted faster-whisper, NOT OpenTranscribe) and merges the
transcript into the message text. Search, the graph and digests then see a
voice note like any other message.

State lives in `messages.media`:
  stt = done | skipped | error, transcript, stt_lang, stt_reason, stt_at.
A row with no `stt` is pending. A file forwarded to several chats shares
`file_id` and is transcribed once.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import Awaitable, Callable

import httpx
import structlog
from sqlalchemy import text

from agent_memory_mcp.config import settings
from agent_memory_mcp.db.engine import async_engine

log = structlog.get_logger(__name__)

AUDIO_KINDS = ("voice", "video_note", "audio", "video")

_LABEL = {
    "voice": "голосовое",
    "video_note": "кружок",
    "audio": "аудио",
    "video": "видео",
}

_EXT = {
    "audio/ogg": "ogg", "audio/mpeg": "mp3", "audio/mp4": "m4a",
    "audio/x-m4a": "m4a", "audio/wav": "wav", "audio/x-wav": "wav",
    "audio/flac": "flac", "audio/webm": "webm", "video/mp4": "mp4",
    "video/webm": "webm", "video/quicktime": "mp4",
}

_PENDING_SQL = text("""
    SELECT m.*, d.owner_id, d.channel_id, d.peer_type, d.channel_username
    FROM messages m
    JOIN domains d ON d.id = m.domain_id
    WHERE m.content_type IN ('voice', 'video_note', 'audio', 'video')
      AND m.media IS NOT NULL
      AND (m.media->>'stt') IS NULL
      AND m.msg_date > now() - make_interval(days => :days)
      AND d.is_active
      AND COALESCE(d.media_ingest, d.peer_type IN ('user', 'chat'))
      AND NOT (d.owner_id = ANY(:skip_owners))
    ORDER BY m.msg_date DESC
    LIMIT :n
""")

# Owners whose Telegram session is down: left out of batches for a while and
# retried later, instead of marking their audio failed forever.
_NO_SESSION_PAUSE = 600
_no_session_until: dict[int, float] = {}


def _skip_owners() -> list[int]:
    import time
    now = time.monotonic()
    for owner, until in list(_no_session_until.items()):
        if until <= now:
            del _no_session_until[owner]
    return list(_no_session_until)

_CACHED_SQL = text("""
    SELECT media FROM messages
    WHERE media IS NOT NULL
      AND (media->>'file_id') = :fid
      AND (media->>'stt') = 'done'
    LIMIT 1
""")

_UPDATE_SQL = text("""
    UPDATE messages SET media = CAST(:media AS jsonb), content = :content
    WHERE id = :id
""")


class VisperUnavailable(Exception):
    """Visper is down or overloaded: leave the batch pending, retry later."""


def skip_reason(media: dict) -> str | None:
    """Why this attachment is not worth sending to Visper, or None."""
    size = media.get("size") or 0
    if size > settings.media_stt_max_mb * 1024 * 1024:
        return f"size {size // (1024 * 1024)} MB > {settings.media_stt_max_mb} MB"
    duration = media.get("duration") or 0
    if duration > settings.media_stt_max_duration_sec:
        return f"duration {duration}s > {settings.media_stt_max_duration_sec}s"
    return None


def _fmt_duration(sec) -> str:
    sec = int(sec or 0)
    return f"{sec // 60}:{sec % 60:02d}"


def merge_transcript(caption: str | None, kind: str, duration, transcript: str) -> str:
    """Message text after transcription: caption (if any) + marked transcript."""
    caption = (caption or "").strip()
    if not transcript:
        return caption
    label = _LABEL.get(kind, kind)
    block = f"[{label} {_fmt_duration(duration)}, расшифровка] {transcript}"
    return f"{caption}\n\n{block}" if caption else block


def upload_name(media: dict) -> str:
    ext = _EXT.get((media.get("mime_type") or "").lower())
    if not ext:
        ext = "ogg" if media.get("kind") == "voice" else "mp4"
    return f"{media.get('kind', 'audio')}.{ext}"


async def transcribe(data: bytes, filename: str, mime: str | None) -> dict:
    """Send bytes to Visper; returns {"text", "language", "duration"}."""
    url = settings.visper_endpoint.rstrip("/") + "/v1/audio/transcriptions"
    headers = {"X-API-Key": settings.visper_api_key, "X-User-Id": settings.visper_user_id}
    try:
        async with httpx.AsyncClient(timeout=660, trust_env=False) as http:
            r = await http.post(
                url,
                headers=headers,
                files={"file": (filename, data, mime or "application/octet-stream")},
                data={"response_format": "json"},
            )
    except httpx.HTTPError as e:
        raise VisperUnavailable(str(e)) from e
    if r.status_code == 429:
        raise VisperUnavailable(f"HTTP {r.status_code}: {r.text[:200]}")
    if r.status_code >= 500:
        # Visper answers 500 both when it is down and when this one file can't
        # be decoded (e.g. a screen recording with no audio track). Treating
        # the latter as "down" retried the same file forever and stalled the
        # whole queue — ask /health which one it is.
        if await visper_healthy():
            raise ValueError(f"Visper could not process this file (HTTP {r.status_code}; no audio track?)")
        raise VisperUnavailable(f"HTTP {r.status_code}: {r.text[:200]}")
    if r.status_code != 200:
        raise ValueError(f"Visper HTTP {r.status_code}: {r.text[:200]}")
    return r.json()


async def visper_healthy() -> bool:
    try:
        async with httpx.AsyncClient(timeout=10, trust_env=False) as http:
            r = await http.get(settings.visper_endpoint.rstrip("/") + "/health")
        return r.status_code == 200 and r.json().get("status") == "ok"
    except Exception:
        return False


class MediaChanged(Exception):
    """The message now holds a different or oversized file than was stored."""


async def _download(client, row: dict) -> bytes | None:
    """Fetch the message again by id and download its media to memory.

    Limits are checked on the live message, not only on stored metadata:
    a message can be edited to carry another file between sync and download.
    The download itself is also cut off at the size limit.
    """
    from agent_memory_mcp.collector.client import TelegramCollector

    wrap = TelegramCollector.__new__(TelegramCollector)
    wrap._client = client
    entity = await wrap._resolve_entity(
        row["channel_id"], row.get("peer_type") or "channel", row.get("channel_username"),
    )
    msg = await client.get_messages(entity, ids=row["telegram_msg_id"])
    if msg is None or not getattr(msg, "media", None):
        return None

    obj = msg.document or msg.photo
    stored_id = (row.get("media") or {}).get("file_id")
    if stored_id is not None and getattr(obj, "id", None) != stored_id:
        raise MediaChanged("file replaced since sync")
    f = msg.file
    reason = skip_reason({"size": getattr(f, "size", None), "duration": getattr(f, "duration", None)})
    if reason:
        raise MediaChanged(reason)

    cap = settings.media_stt_max_mb * 1024 * 1024
    buf = bytearray()
    async for chunk in client.iter_download(msg.document):
        buf.extend(chunk)
        if len(buf) > cap:
            raise MediaChanged(f"download exceeded {settings.media_stt_max_mb} MB")
    return bytes(buf)


async def _save(row: dict, media: dict, content: str) -> None:
    async with async_engine.begin() as conn:
        await conn.execute(
            _UPDATE_SQL,
            {"media": json.dumps(media, ensure_ascii=False), "content": content, "id": row["id"]},
        )


async def _reindex(rows: list[dict]) -> None:
    """Run the incremental pipeline on transcribed messages, per source."""
    from agent_memory_mcp.db import queries
    from agent_memory_mcp.models.messages import pg_row_to_processed
    from agent_memory_mcp.models.schema import DomainSchema
    from agent_memory_mcp.pipeline.pipelines import run_incremental_ingestion

    by_domain: dict = {}
    for r in rows:
        by_domain.setdefault(r["domain_id"], []).append(r)
    for domain_id, items in by_domain.items():
        try:
            schema_row = await queries.get_active_schema(async_engine, domain_id)
            if not schema_row:
                continue  # keyword search already sees the text (content_tsv trigger)
            schema = DomainSchema(**schema_row["schema_json"])
            processed = [pg_row_to_processed(r, r["channel_id"]) for r in items]
            await run_incremental_ingestion(processed, str(domain_id), schema)
        except Exception:
            log.exception("media_stt_reindex_failed", domain_id=str(domain_id))


async def run_once(get_client: Callable[[dict], Awaitable[object | None]]) -> int:
    """Transcribe one batch of pending audio. Returns how many were finished."""
    async with async_engine.begin() as conn:
        rows = [dict(r) for r in (await conn.execute(
            _PENDING_SQL,
            {"days": settings.media_stt_lookback_days, "n": settings.media_stt_batch,
             "skip_owners": _skip_owners()},
        )).mappings().all()]
    if not rows:
        return 0

    done_rows: list[dict] = []
    finished = 0
    for row in rows:
        media = dict(row["media"])
        now = datetime.now(timezone.utc).isoformat()

        reason = skip_reason(media)
        if reason:
            media.update(stt="skipped", stt_reason=reason, stt_at=now)
            await _save(row, media, row.get("content") or "")
            finished += 1
            continue

        fid = media.get("file_id")
        cached = None
        if fid is not None:
            async with async_engine.begin() as conn:
                cached = (await conn.execute(_CACHED_SQL, {"fid": str(fid)})).scalar()

        try:
            if cached:
                result = {"text": cached.get("transcript", ""), "language": cached.get("stt_lang")}
                media["stt_cached"] = True
            else:
                client = await get_client(row)
                if client is None:
                    # Owner's Telegram is not connected: pause this owner and
                    # retry later (reconnecting must not leave audio failed).
                    import time
                    log.warning("media_stt_no_client", owner_id=row["owner_id"])
                    _no_session_until[row["owner_id"]] = time.monotonic() + _NO_SESSION_PAUSE
                    continue
                data = await _download(client, row)
                if data is None:
                    media.update(stt="error", stt_reason="message or media gone", stt_at=now)
                    await _save(row, media, row.get("content") or "")
                    finished += 1
                    continue
                result = await transcribe(data, upload_name(media), media.get("mime_type"))
        except VisperUnavailable as e:
            log.warning("media_stt_visper_unavailable", error=str(e))
            break  # whole batch waits for the next round
        except Exception as e:
            log.warning("media_stt_failed", message_id=str(row["id"]), error=str(e))
            media.update(stt="error", stt_reason=str(e)[:300], stt_at=now)
            await _save(row, media, row.get("content") or "")
            finished += 1
            continue

        transcript = (result.get("text") or "").strip()
        media.update(stt="done", transcript=transcript, stt_lang=result.get("language"), stt_at=now)
        content = merge_transcript(row.get("content"), media.get("kind", row["content_type"]),
                                   media.get("duration"), transcript)
        await _save(row, media, content)
        finished += 1
        if transcript:
            done_rows.append({**row, "content": content, "media": media})
        log.info(
            "media_stt_done",
            message_id=str(row["id"]),
            kind=media.get("kind"),
            duration=media.get("duration"),
            chars=len(transcript),
            cached=bool(cached),
        )

    if done_rows:
        await _reindex(done_rows)
    return finished


async def loop(get_client: Callable[[dict], Awaitable[object | None]], is_running: Callable[[], bool]) -> None:
    """Background loop; started by the scheduler when Visper is configured."""
    log.info("media_stt_started", endpoint=settings.visper_endpoint, lookback_days=settings.media_stt_lookback_days)
    while is_running():
        try:
            n = await run_once(get_client)
        except Exception:
            log.exception("media_stt_batch_failed")
            n = 0
        # A full batch means more is waiting: go again soon.
        await asyncio.sleep(2 if n >= settings.media_stt_batch else settings.media_stt_interval)
