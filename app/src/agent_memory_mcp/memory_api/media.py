"""Media for agents (issue #30, steps 3–5).

The server keeps media metadata and transcribes audio (pipeline/media_stt.py);
seeing pictures, frames and documents is the connected agent's job:

- get_media: a photo comes back as an image in the tool result; anything else
  as a short-lived signed link that streams the file from Telegram (nothing
  is stored on our side).
- save_media_analysis: the agent's description / extracted text is merged
  into the message and re-indexed — search, graph and digests see it.
- list_unprocessed_media: what still has no agent analysis.

Every message lookup is checked against the owner of its source.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from datetime import datetime, timezone
from uuid import UUID

import structlog
from sqlalchemy import text

from agent_memory_mcp.config import settings
from agent_memory_mcp.db.engine import async_engine

log = structlog.get_logger(__name__)

VISUAL_KINDS = ("photo", "video", "video_note", "document")
ALL_KINDS = ("photo", "video", "video_note", "document", "voice", "audio")
_LABEL = {
    "photo": "фото", "video": "видео", "video_note": "кружок", "document": "документ",
    "voice": "голосовое", "audio": "аудио", "gif": "gif", "sticker": "стикер",
}
_INLINE_IMAGE_MAX = 5 * 1024 * 1024
_URL_TTL = 15 * 60
_ANALYSIS_MAX = 20_000

_ROW_SQL = text("""
    SELECT m.*, d.owner_id, d.channel_id, d.peer_type, d.channel_username, d.media_ingest
    FROM messages m JOIN domains d ON d.id = m.domain_id
    WHERE m.id = :id
""")


def media_ingest_on(domain: dict) -> bool:
    """Effective audio-transcription switch: explicit flag, else chats yes / channels no."""
    v = domain.get("media_ingest")
    if v is not None:
        return bool(v)
    return (domain.get("peer_type") or "channel") in ("user", "chat")


def media_block(row: dict) -> dict | None:
    """Compact media info for tool output (the transcript itself is in `content`)."""
    m = row.get("media")
    if not m:
        return None
    out = {k: m[k] for k in ("kind", "mime_type", "size", "duration", "file_name", "width", "height") if k in m}
    if m.get("kind") in ("voice", "audio", "video", "video_note"):
        out["transcript_status"] = m.get("stt", "pending")
    out["agent_analysis"] = bool(m.get("agent_analysis"))
    return out


async def get_owned_row(owner_id: int, message_id: str) -> dict | None:
    """Message + its source, only if the source belongs to owner_id."""
    try:
        mid = UUID(message_id)
    except (ValueError, TypeError):
        return None
    async with async_engine.begin() as conn:
        row = (await conn.execute(_ROW_SQL, {"id": mid})).mappings().first()
    if row is None or row["owner_id"] != owner_id:
        return None
    return dict(row)


# ---------------- signed download links ----------------

def _key() -> bytes:
    return hashlib.sha256(b"amm-media-url:" + settings.telegram_bot_token.encode()).digest()


def sign(message_id: str, exp: int) -> str:
    return hmac.new(_key(), f"{message_id}:{exp}".encode(), hashlib.sha256).hexdigest()


def _media_path(message_id: str, exp: int) -> str:
    return f"/api/v1/media/{message_id}?exp={exp}&sig={sign(message_id, exp)}"


def signed_url(message_id: str, ttl: int = _URL_TTL) -> tuple[str, int]:
    exp = int(time.time()) + ttl
    return settings.public_base_url.rstrip("/") + _media_path(message_id, exp), exp


def lan_url(message_id: str, exp: int) -> str | None:
    """The same signed link through the local network, or None if not configured."""
    base = settings.lan_base_url.rstrip("/")
    return base + _media_path(message_id, exp) if base else None


def verify(message_id: str, exp: int, sig: str) -> bool:
    if exp < time.time():
        return False
    return hmac.compare_digest(sign(message_id, exp), sig or "")


# ---------------- Telegram access ----------------

async def _live_message(row: dict):
    """Owner's Telethon client + the live message, or (None, None)."""
    from agent_memory_mcp.collector import pool as pool_mod
    from agent_memory_mcp.collector.client import TelegramCollector

    if pool_mod.collector_pool is None:
        return None, None
    uc = await pool_mod.collector_pool.get_collector(row["owner_id"])
    if uc is None:
        return None, None
    client = uc.client
    wrap = TelegramCollector.__new__(TelegramCollector)
    wrap._client = client
    entity = await wrap._resolve_entity(
        row["channel_id"], row.get("peer_type") or "channel", row.get("channel_username"),
    )
    msg = await client.get_messages(entity, ids=row["telegram_msg_id"])
    if msg is None or not getattr(msg, "media", None):
        return client, None
    stored = (row.get("media") or {}).get("file_id")
    obj = msg.document or msg.photo
    if stored is not None and getattr(obj, "id", None) != stored:
        return client, None  # file replaced since sync
    return client, msg


_FILL_SQL = text("""
    UPDATE messages SET media = CAST(:media AS jsonb), content_type = :ctype
    WHERE id = :id AND media IS NULL
""")


async def fill_media_on_demand(row: dict) -> dict | None:
    """Metadata for a message stored before `media` existed (or in a channel
    the 30-day re-read skipped): look at the live message once and save it.

    Returns the media dict (and updates `row`) or None if there's no file.
    """
    from agent_memory_mcp.collector.client import _content_type, extract_media_info

    _client, msg = await _live_message(row)
    if msg is None:
        return None
    ctype = _content_type(msg)
    info = extract_media_info(msg, ctype)
    if not info:
        return None
    async with async_engine.begin() as conn:
        await conn.execute(_FILL_SQL, {"media": json.dumps(info), "ctype": ctype, "id": row["id"]})
    row["media"], row["content_type"] = info, ctype
    return info


async def inline_image(row: dict) -> tuple[bytes, str] | None:
    """Photo (or small image document) bytes + format, for returning as an image."""
    m = row.get("media") or {}
    kind, mime = m.get("kind"), (m.get("mime_type") or "")
    is_image = kind == "photo" or (kind == "document" and mime.startswith("image/"))
    if not is_image or (m.get("size") or 0) > _INLINE_IMAGE_MAX:
        return None
    client, msg = await _live_message(row)
    if msg is None:
        return None
    if (getattr(msg.file, "size", 0) or 0) > _INLINE_IMAGE_MAX:
        return None
    data = await client.download_media(msg, file=bytes)
    fmt = "png" if mime == "image/png" else "webp" if mime == "image/webp" else "jpeg"
    return data, fmt


async def stream(row: dict):
    """Async byte chunks of the live file, cut off at media_download_max_mb."""
    client, msg = await _live_message(row)
    if msg is None:
        raise FileNotFoundError("message or media gone")
    cap = settings.media_download_max_mb * 1024 * 1024
    if (getattr(msg.file, "size", 0) or 0) > cap:
        raise ValueError(f"file over {settings.media_download_max_mb} MB")
    sent = 0
    target = msg.document or msg.photo
    if msg.photo:
        yield await client.download_media(msg, file=bytes)
        return
    async for chunk in client.iter_download(target):
        sent += len(chunk)
        if sent > cap:
            return
        yield chunk


# ---------------- agent analysis ----------------

def merge_analysis(content: str, previous_block: str | None, kind: str, analysis: str) -> tuple[str, str]:
    """Replace the previous agent block (if any) with the new one."""
    base = content or ""
    if previous_block and previous_block in base:
        base = base.replace(previous_block, "").rstrip()
    block = f"[{_LABEL.get(kind, kind)}, разбор агента] {analysis.strip()}"
    return (f"{base}\n\n{block}" if base.strip() else block), block


async def save_analysis(row: dict, analysis: str) -> dict:
    from agent_memory_mcp.pipeline import media_stt

    analysis = (analysis or "").strip()[:_ANALYSIS_MAX]
    if not analysis:
        raise ValueError("analysis is empty")
    media = dict(row.get("media") or {})
    if not media:
        raise ValueError("message has no media")
    content, block = merge_analysis(row.get("content") or "", media.get("agent_block"),
                                    media.get("kind", row.get("content_type")), analysis)
    media.update(agent_analysis=analysis, agent_block=block,
                 agent_at=datetime.now(timezone.utc).isoformat())
    await media_stt._save(row, media, content)
    await media_stt._reindex([{**row, "content": content, "media": media}])
    return {"id": str(row["id"]), "saved_chars": len(analysis), "content": content[:500]}


_UNPROCESSED_SQL = """
    SELECT m.id, m.content, m.content_type, m.media, m.msg_date, m.sender_name,
           m.telegram_msg_id, d.channel_username, d.channel_id, d.display_name
    FROM messages m JOIN domains d ON d.id = m.domain_id
    WHERE m.domain_id = ANY(:dids)
      AND d.owner_id = :owner
      AND m.media IS NOT NULL
      AND m.content_type = ANY(:kinds)
      AND (m.media->>'agent_analysis') IS NULL
      AND (CAST(:since AS timestamptz) IS NULL OR m.msg_date >= :since)
    ORDER BY m.msg_date DESC
    LIMIT :n
"""


async def list_unprocessed(owner_id: int, domain_ids: list, kinds: list[str], since, limit: int) -> list[dict]:
    async with async_engine.begin() as conn:
        rows = (await conn.execute(text(_UNPROCESSED_SQL), {
            "dids": list(domain_ids), "owner": owner_id, "kinds": kinds, "since": since, "n": limit,
        })).mappings().all()
    out = []
    for r in rows:
        r = dict(r)
        out.append({
            "id": str(r["id"]),
            "date": str(r["msg_date"]),
            "sender": r.get("sender_name"),
            "source": f"@{r['channel_username']}" if r.get("channel_username") else r.get("display_name"),
            "caption": (r.get("content") or "")[:200],
            "media": media_block(r),
        })
    return out


async def set_media_ingest(owner_id: int, source_id: str, enabled: bool | None) -> dict | None:
    """Set the audio-transcription switch for one of owner's sources."""
    from agent_memory_mcp.db import queries as db_q

    try:
        sid = UUID(source_id)
    except (ValueError, TypeError):
        return None
    d = await db_q.get_domain(async_engine, sid)
    if not d or d["owner_id"] != owner_id:
        return None
    await db_q.update_domain(async_engine, sid, media_ingest=enabled)
    d["media_ingest"] = enabled
    return {"source_id": source_id, "media_ingest": media_ingest_on(d), "explicit": enabled is not None}


def dumps(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, default=str)
