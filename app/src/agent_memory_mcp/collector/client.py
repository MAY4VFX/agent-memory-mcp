"""Telethon-based Telegram channel collector."""

from __future__ import annotations

import asyncio
import re
import time

import structlog
from telethon import TelegramClient
from telethon.errors import (
    ChannelPrivateError,
    ChatAdminRequiredError,
    FloodWaitError,
    TakeoutInitDelayError,
    TakeoutInvalidError,
)
from telethon.sessions import StringSession
from telethon.tl.types import Channel, Message, MessageMediaWebPage, PeerChannel, User

from agent_memory_mcp.config import settings
from agent_memory_mcp.models.messages import TelegramMessage

log = structlog.get_logger()

# Private invite links: t.me/+<hash> or t.me/joinchat/<hash>. The hash is
# base64url (may contain - and _), NOT a username — it must be resolved via
# the invite flow, not get_entity().
_INVITE_RE = re.compile(
    r"(?:https?://)?(?:t\.me|telegram\.me)/(?:joinchat/|\+)([a-zA-Z0-9_-]+)",
)
# Public username links: t.me/<username> (no leading +).
_USERNAME_RE = re.compile(
    r"(?:https?://)?(?:t\.me|telegram\.me)/([a-zA-Z0-9_]+)",
)


def _parse_invite_hash(link: str) -> str | None:
    """Return the invite hash for a private invite link, else None."""
    m = _INVITE_RE.search(link.strip())
    return m.group(1) if m else None


def _parse_channel_username(link: str) -> str:
    """Extract username from public Telegram link / @handle formats."""
    link = link.strip()
    if link.startswith("@"):
        return link[1:]
    m = _USERNAME_RE.search(link)
    if m:
        return m.group(1)
    # Assume bare username
    return link


async def _resolve_invite(client, invite_hash: str) -> dict:
    """Resolve a private invite hash, joining the chat if not already a member."""
    from telethon.errors import (
        InviteHashExpiredError,
        InviteHashInvalidError,
        UserAlreadyParticipantError,
    )
    from telethon.tl.functions.messages import (
        CheckChatInviteRequest,
        ImportChatInviteRequest,
    )
    from telethon.tl.types import ChatInviteAlready

    try:
        invite = await client(CheckChatInviteRequest(invite_hash))
    except (InviteHashExpiredError, InviteHashInvalidError) as e:
        raise ValueError(f"Invalid or expired invite link: {e}") from e

    if isinstance(invite, ChatInviteAlready):
        # Already a member — invite.chat is the resolved entity.
        chat = invite.chat
    else:
        # ChatInvite / ChatInvitePeek — join to get persistent access.
        try:
            updates = await client(ImportChatInviteRequest(invite_hash))
            chat = updates.chats[0] if updates.chats else None
        except UserAlreadyParticipantError:
            chat = getattr(invite, "chat", None)
        except (InviteHashExpiredError, InviteHashInvalidError) as e:
            raise ValueError(f"Invalid or expired invite link: {e}") from e

    if not isinstance(chat, Channel):
        raise ValueError("Invite link does not resolve to a channel/supergroup")
    return {"channel_id": chat.id, "title": chat.title, "username": chat.username or ""}


class LinkIsPersonError(ValueError):
    """The @username belongs to a person, not a channel — add it as a DM dialog."""

    def __init__(self, link: str, user_id: int) -> None:
        super().__init__(f"'{link}' is a person, not a channel/supergroup")
        self.user_id = user_id


async def resolve_link(client, link: str) -> dict:
    """Resolve a public link/@username or private invite link to channel info.

    Shared by TelegramCollector and the pool's _UserCollector. Private invite
    links (t.me/+hash, t.me/joinchat/hash) go through the invite flow; public
    links/@usernames go through get_entity.

    Returns dict with keys: channel_id, title, username (empty for private).
    """
    invite_hash = _parse_invite_hash(link)
    if invite_hash:
        return await _resolve_invite(client, invite_hash)

    username = _parse_channel_username(link)
    entity = await client.get_entity(username)
    if isinstance(entity, User) and not entity.bot:
        raise LinkIsPersonError(link, entity.id)
    if not isinstance(entity, Channel):
        raise ValueError(f"'{link}' is not a channel/supergroup")
    return {
        "channel_id": entity.id,
        "title": entity.title,
        "username": entity.username or username,
    }


def extract_fwd_info(msg: Message) -> dict:
    """Extract forward attribution from an already-fetched Telethon message.

    Reads only what Telethon already resolved for this message from the same
    API response (``msg.fwd_from`` header + entities Telethon attaches while
    building ``msg.forward``) — this does NOT perform extra MTProto requests.
    As a result, ``fwd_from_id`` is reliably populated whenever the forward
    header carries a peer, but ``fwd_from_name`` / ``fwd_from_username`` can
    stay ``None`` when the original user/channel wasn't included in the same
    response (e.g. very old / since-deleted accounts) — that's an accepted
    gap, not a bug: resolving it would require a dedicated get_entity() call
    per forwarded message.

    Returns a dict with fwd_from_id, fwd_from_name, fwd_from_username,
    fwd_date — all None for a non-forwarded message.
    """
    fwd = msg.fwd_from
    if fwd is None:
        return {
            "fwd_from_id": None,
            "fwd_from_name": None,
            "fwd_from_username": None,
            "fwd_date": None,
        }

    fwd_from_id: int | None = None
    fwd_from_name: str | None = fwd.from_name or None
    fwd_from_username: str | None = None

    forward = getattr(msg, "forward", None)
    if forward is not None:
        entity = forward.sender or forward.chat
        if forward.sender_id is not None:
            fwd_from_id = forward.sender_id
        elif forward.chat_id is not None:
            fwd_from_id = forward.chat_id
        if entity is not None:
            fwd_from_name = fwd_from_name or (
                getattr(entity, "title", None) or getattr(entity, "first_name", None)
            )
            fwd_from_username = getattr(entity, "username", None)

    if fwd_from_name is None:
        fwd_from_name = fwd.post_author or None

    return {
        "fwd_from_id": fwd_from_id,
        "fwd_from_name": fwd_from_name,
        "fwd_from_username": fwd_from_username,
        "fwd_date": fwd.date,
    }


def extract_sender_info(msg: Message) -> dict:
    """Display name + @username of a message's direct sender (issue #27).

    Reads ``msg.sender`` — the entity Telethon already resolved for this
    message in the same ``iter_messages`` page, no extra API call. Unlike
    ``extract_fwd_info`` this is about who *sent* the message, not who it was
    originally authored by if forwarded.

    ``username`` is None for the many Telegram users who simply don't have
    one — that's normal, not a missing-data bug.
    """
    sender = getattr(msg, "sender", None)
    if not sender:
        return {"sender_name": None, "sender_username": None}
    return {
        "sender_name": getattr(sender, "title", None) or getattr(sender, "first_name", None),
        "sender_username": getattr(sender, "username", None),
    }


def _participant_is_admin(participant) -> bool:
    """True for an admin/creator participant relation (issue #28).

    Duck-typed on the class name Telethon attaches as `.participant` to each
    `iter_participants` result, rather than importing every concrete
    ChannelParticipant*/ChatParticipant* subtype — Telegram's participant
    type zoo is large and not exhaustively worth naming here.
    """
    if participant is None:
        return False
    return type(participant).__name__ in {
        "ChannelParticipantAdmin",
        "ChannelParticipantCreator",
        "ChatParticipantAdmin",
        "ChatParticipantCreator",
    }


def _forum_topics_request():
    """(request class, peer kwarg name) for listing forum topics.

    Newer Telegram layers moved the call to ``messages.GetForumTopicsRequest``
    (``peer=``); older Telethon builds only have
    ``channels.GetForumTopicsRequest`` (``channel=``). Support both so the
    requirements range (telethon>=1.37,<2) keeps working.
    """
    from telethon.tl.functions import channels as _ch
    from telethon.tl.functions import messages as _msgs
    if hasattr(_msgs, "GetForumTopicsRequest"):
        return _msgs.GetForumTopicsRequest, "peer"
    return _ch.GetForumTopicsRequest, "channel"


def _content_type(msg: Message) -> str:
    """Most specific kind first: voice notes, round videos, stickers, GIFs and
    audio are all documents in Telethon, so `document` must come last — it
    used to come first and swallowed them (issue #30). A link preview is text:
    `msg.photo` also returns the preview's picture."""
    if isinstance(msg.media, MessageMediaWebPage):
        return "text"
    if msg.voice:
        return "voice"
    if msg.video_note:
        return "video_note"
    if msg.sticker:
        return "sticker"
    if msg.gif:
        return "gif"
    if msg.audio:
        return "audio"
    if msg.video:
        return "video"
    if msg.photo:
        return "photo"
    if msg.document:
        return "document"
    if msg.poll:
        return "poll"
    if msg.geo:
        return "geo"
    return "text"


_MEDIA_KINDS = frozenset({
    "voice", "video_note", "sticker", "gif", "audio", "video", "photo", "document",
})


def extract_media_info(msg: Message, content_type: str) -> dict | None:
    """Attachment metadata kept for every media message, caption or not.

    `file_id` is the Telegram document/photo id: forwarded copies of one file
    share it, so it is the dedupe key for transcription later (issue #30).
    """
    if content_type not in _MEDIA_KINDS:
        return None
    obj = msg.document or msg.photo
    f = msg.file
    info = {
        "kind": content_type,
        "file_id": getattr(obj, "id", None),
        "mime_type": getattr(f, "mime_type", None),
        "size": getattr(f, "size", None),
        "duration": getattr(f, "duration", None),
        "file_name": getattr(f, "name", None),
        "width": getattr(f, "width", None),
        "height": getattr(f, "height", None),
    }
    return {k: v for k, v in info.items() if v is not None}


class TelegramCollector:
    """Collect messages from Telegram channels via Telethon."""

    _FOLDER_CACHE_TTL = 300  # 5 min

    def __init__(self) -> None:
        proxy = None
        if settings.telegram_proxy:
            # Parse socks5://host:port
            from python_socks import ProxyType
            url = settings.telegram_proxy
            host = url.split("://")[1].split(":")[0]
            port = int(url.split(":")[-1])
            proxy = (ProxyType.SOCKS5, host, port)
        self._client = TelegramClient(
            StringSession(settings.telegram_session),
            settings.telegram_api_id,
            settings.telegram_api_hash,
            proxy=proxy,
        )
        self._folder_cache: list[dict] | None = None
        self._folder_cache_ts: float = 0

    async def connect(self) -> None:
        await self._client.connect()
        if not await self._client.is_user_authorized():
            raise RuntimeError(
                "Telethon session is not authorized. "
                "Run `python -m agent_memory_mcp.scripts.auth_telethon` first."
            )
        log.info("telethon_connected")

    async def resolve_channel(self, link: str) -> dict:
        """Resolve a channel link/username to basic info.

        Returns dict with keys: channel_id, title, username (empty for private).
        """
        return await resolve_link(self._client, link)

    async def fetch_messages(
        self,
        channel_id: int,
        limit: int | None = None,
        min_id: int = 0,
        since_date=None,
        channel_username: str | None = None,
        use_takeout: bool = False,
        peer_type: str = "channel",
    ) -> list[TelegramMessage]:
        """Fetch messages from a chat.

        Args:
            channel_id: Telegram chat/channel ID (bare, as stored on the domain).
            limit: Max messages to fetch (None = all available).
            min_id: Fetch messages with ID > min_id (incremental sync).
            since_date: Only fetch messages AFTER this date (newest first,
                stops when hitting messages older than since_date).
            channel_username: Fallback username if PeerChannel lookup fails
                (entity cache lost after container restart).
            use_takeout: Use Telegram takeout session for lower rate limits
                (recommended for initial sync of large chats).
            peer_type: "channel" (channel/supergroup → PeerChannel) or "chat"
                (basic group → PeerChat).

        Returns:
            List of TelegramMessage objects, oldest-first.
        """
        entity = await self._resolve_entity(channel_id, peer_type, channel_username)

        if use_takeout:
            return await self._fetch_with_takeout(
                entity, channel_id, limit, min_id, since_date,
            )
        return await self._paginated_fetch(
            self._client, entity, channel_id, limit, min_id, since_date,
        )

    async def _resolve_entity(
        self, channel_id: int, peer_type: str, channel_username: str | None,
    ):
        """Resolve a stored (channel_id, peer_type) to a Telethon entity.

        Shared by fetch_messages and iter_participants — same PeerChat/
        PeerUser/PeerChannel resolution with the same cold-cache retry.
        """
        if peer_type == "chat":
            # Basic group: PeerChat needs no access_hash. Refresh dialogs and
            # retry once on a cold cache.
            from telethon.tl.types import PeerChat
            try:
                return await self._client.get_entity(PeerChat(channel_id))
            except (ValueError, Exception):
                await self._client.get_dialogs()
                return await self._client.get_entity(PeerChat(channel_id))
        elif peer_type == "user":
            # Private 1:1 dialog: PeerUser needs access_hash from the session
            # cache; refresh dialogs and retry once on a cold cache.
            from telethon.tl.types import PeerUser
            try:
                return await self._client.get_entity(PeerUser(channel_id))
            except (ValueError, Exception):
                await self._client.get_dialogs()
                return await self._client.get_entity(PeerUser(channel_id))
        else:
            # Channel/supergroup: PeerChannel first (fast, uses session cache),
            # fall back to username, else refresh dialogs and retry.
            try:
                return await self._client.get_entity(PeerChannel(channel_id))
            except ValueError:
                if channel_username:
                    log.warning(
                        "peer_channel_cache_miss_fallback_username",
                        channel_id=channel_id,
                        username=channel_username,
                    )
                    return await self._client.get_entity(channel_username)
                else:
                    log.warning(
                        "peer_channel_cache_miss_refresh_dialogs",
                        channel_id=channel_id,
                    )
                    await self._client.get_dialogs()
                    return await self._client.get_entity(PeerChannel(channel_id))

    async def iter_participants(
        self,
        channel_id: int,
        peer_type: str = "channel",
        channel_username: str | None = None,
    ) -> dict:
        """Fetch full chat/supergroup membership — issue #28.

        Unlike authors derived from messages, this reflects Telegram's actual
        member list, silent members included. `peer_type="user"` (1:1
        dialogs) has no membership concept and is reported as
        "not_applicable" without hitting Telegram.

        CRITICAL (postmortem 2026-08-30): a refusal to enumerate — broadcast
        channel without admin rights, FloodWait, a privacy restriction — must
        never come back looking like an empty group. Both `status` and
        `reason` exist so the caller (and ultimately the agent) can tell
        "genuinely nobody there" from "couldn't check, here's why".

        Returns:
            {
                "status": "ok" | "not_applicable" | "forbidden" | "error",
                "participants": [{user_id, username, first_name, last_name,
                                   is_bot, is_admin}, ...],
                "reason": str | None,  # human-readable cause, set iff status != "ok"
            }
        """
        if peer_type == "user":
            return {
                "status": "not_applicable",
                "participants": [],
                "reason": "личный диалог — состава участников не существует",
            }

        try:
            entity = await self._resolve_entity(channel_id, peer_type, channel_username)
        except Exception as e:
            log.warning(
                "participants_resolve_entity_failed", channel_id=channel_id, error=str(e),
            )
            return {
                "status": "error",
                "participants": [],
                "reason": f"не удалось получить чат: {e}",
            }

        participants: list[dict] = []
        try:
            async for user in self._client.iter_participants(entity):
                participants.append({
                    "user_id": user.id,
                    "username": getattr(user, "username", None),
                    "first_name": getattr(user, "first_name", None),
                    "last_name": getattr(user, "last_name", None),
                    "is_bot": bool(getattr(user, "bot", False)),
                    "is_admin": _participant_is_admin(getattr(user, "participant", None)),
                })
        except ChatAdminRequiredError:
            log.warning("participants_forbidden_admin_required", channel_id=channel_id)
            return {
                "status": "forbidden",
                "participants": [],
                "reason": "нужны права администратора (обычно broadcast-канал без прав)",
            }
        except ChannelPrivateError:
            log.warning("participants_forbidden_private", channel_id=channel_id)
            return {
                "status": "forbidden",
                "participants": [],
                "reason": "канал приватный, доступ к участникам запрещён",
            }
        except FloodWaitError as e:
            log.warning("participants_flood_wait", channel_id=channel_id, seconds=e.seconds)
            return {
                "status": "error",
                "participants": [],
                "reason": f"flood wait {e.seconds}s — Telegram временно ограничил запросы",
            }
        except Exception as e:
            log.exception("participants_fetch_error", channel_id=channel_id)
            return {"status": "error", "participants": [], "reason": str(e)}

        return {"status": "ok", "participants": participants, "reason": None}

    _FORUM_TOPICS_PAGE = 100
    _FORUM_TOPICS_MAX_PAGES = 10  # ≤1000 topics per refresh — never a runaway loop

    async def fetch_forum_topics(
        self,
        channel_id: int,
        peer_type: str = "channel",
        channel_username: str | None = None,
    ) -> dict:
        """Real titles of a forum supergroup's topics (GetForumTopicsRequest).

        Only channel-type peers whose entity has ``forum=True`` are asked;
        anything else is ``not_applicable`` without a topics request. A refusal
        or FloodWait comes back as ``status="error"`` with a reason — never as
        an empty "no topics" list, and never raised into the sync.

        Returns:
            {
                "status": "ok" | "not_applicable" | "error",
                "topics": [{topic_id, title, is_closed}, ...],
                "reason": str | None,
            }
        """
        if peer_type != "channel":
            return {
                "status": "not_applicable",
                "topics": [],
                "reason": "не супергруппа — тем форума не бывает",
            }
        try:
            entity = await self._resolve_entity(channel_id, peer_type, channel_username)
        except Exception as e:
            log.warning("forum_topics_resolve_entity_failed", channel_id=channel_id, error=str(e))
            return {"status": "error", "topics": [], "reason": f"не удалось получить чат: {e}"}
        if not getattr(entity, "forum", False):
            return {
                "status": "not_applicable",
                "topics": [],
                "reason": "чат без режима тем (forum)",
            }

        request_cls, peer_kw = _forum_topics_request()
        topics: list[dict] = []
        seen: set[int] = set()
        offset_date, offset_id, offset_topic = None, 0, 0
        try:
            for _ in range(self._FORUM_TOPICS_MAX_PAGES):
                res = await self._client(request_cls(
                    **{peer_kw: entity},
                    offset_date=offset_date,
                    offset_id=offset_id,
                    offset_topic=offset_topic,
                    limit=self._FORUM_TOPICS_PAGE,
                ))
                page = list(getattr(res, "topics", None) or [])
                msg_dates = {
                    getattr(m, "id", None): getattr(m, "date", None)
                    for m in (getattr(res, "messages", None) or [])
                }
                new_on_page = 0
                for t in page:
                    tid = getattr(t, "id", None)
                    title = getattr(t, "title", None)  # ForumTopicDeleted has none
                    if tid is None or tid in seen:
                        continue
                    seen.add(tid)
                    new_on_page += 1
                    if title and not getattr(t, "title_missing", False):
                        topics.append({
                            "topic_id": tid,
                            "title": title,
                            "is_closed": bool(getattr(t, "closed", False)),
                        })
                if len(page) < self._FORUM_TOPICS_PAGE or new_on_page == 0:
                    break
                last = page[-1]
                offset_topic = getattr(last, "id", 0) or 0
                offset_id = getattr(last, "top_message", 0) or 0
                offset_date = msg_dates.get(offset_id) or getattr(last, "date", None)
                await asyncio.sleep(1.0)
        except FloodWaitError as e:
            # Telethon already sleeps through short waits (flood_sleep_threshold);
            # a long one ends this refresh — the scheduler retries later.
            log.warning("forum_topics_flood_wait", channel_id=channel_id, seconds=e.seconds)
            return {
                "status": "error",
                "topics": [],
                "reason": f"flood wait {e.seconds}s — Telegram временно ограничил запросы",
            }
        except (ChannelPrivateError, ChatAdminRequiredError) as e:
            log.warning("forum_topics_forbidden", channel_id=channel_id, error=str(e))
            return {"status": "error", "topics": [], "reason": f"нет доступа к темам: {e}"}
        except Exception as e:
            log.exception("forum_topics_fetch_error", channel_id=channel_id)
            return {"status": "error", "topics": [], "reason": str(e)[:500]}

        return {"status": "ok", "topics": topics, "reason": None}

    async def _fetch_with_takeout(
        self, entity, channel_id, limit, min_id, since_date,
    ) -> list[TelegramMessage]:
        """Fetch using takeout session (lower flood limits)."""
        MAX_TAKEOUT_DELAY = 300  # max seconds to wait for takeout init

        for attempt in range(2):
            try:
                async with self._client.takeout(megagroups=True) as takeout:
                    log.info("takeout_session_started", channel_id=channel_id)
                    return await self._paginated_fetch(
                        takeout, entity, channel_id, limit, min_id, since_date,
                        wait_time=0, chunk_pause=0.5,
                    )
            except TakeoutInitDelayError as e:
                if e.seconds > MAX_TAKEOUT_DELAY:
                    log.warning(
                        "takeout_delay_too_long",
                        channel_id=channel_id,
                        seconds=e.seconds,
                    )
                    break  # fall back to regular fetch
                log.info(
                    "takeout_init_delay",
                    channel_id=channel_id,
                    seconds=e.seconds,
                )
                await asyncio.sleep(e.seconds)
            except TakeoutInvalidError:
                log.warning("takeout_invalidated", channel_id=channel_id)
                break  # fall back to regular fetch
            except Exception:
                if attempt == 0:
                    log.exception("takeout_failed_fallback", channel_id=channel_id)
                    break  # fall back to regular fetch
                raise

        log.info("takeout_fallback_regular", channel_id=channel_id)
        return await self._paginated_fetch(
            self._client, entity, channel_id, limit, min_id, since_date,
        )

    async def _paginated_fetch(
        self,
        client,
        entity,
        channel_id: int,
        limit: int | None,
        min_id: int,
        since_date,
        wait_time: float | None = None,
        chunk_pause: float = 1.0,
    ) -> list[TelegramMessage]:
        """Paginated fetch in chunks with retry on errors."""
        CHUNK_SIZE = 3000
        MAX_FLOOD_RETRIES = 5

        results: list[TelegramMessage] = []
        offset_id = 0  # 0 = start from newest
        remaining = limit  # None = unlimited

        iter_kwargs: dict = {}
        if wait_time is not None:
            iter_kwargs["wait_time"] = wait_time

        while True:
            batch_limit = (
                min(CHUNK_SIZE, remaining) if remaining is not None else CHUNK_SIZE
            )
            chunk: list[TelegramMessage] = []
            # Telegram's limit counts every item, MessageService (calls, pins,
            # joins) included, while only Message lands in chunk. Pagination
            # must follow the raw stream: comparing len(chunk) to batch_limit
            # cut a 3000-item page with 2 service items short at 2998.
            raw_count = 0
            last_raw_id: int | None = None
            hit_date_limit = False

            # Retry loop for current chunk
            last_error: Exception | None = None
            for flood_attempt in range(MAX_FLOOD_RETRIES):
                try:
                    chunk = []
                    raw_count = 0
                    last_raw_id = None
                    async for msg in client.iter_messages(
                        entity,
                        limit=batch_limit,
                        min_id=min_id,
                        offset_id=offset_id,
                        **iter_kwargs,
                    ):
                        if since_date and msg.date and msg.date < since_date:
                            hit_date_limit = True
                            break

                        raw_count += 1
                        last_raw_id = msg.id

                        if not isinstance(msg, Message):
                            continue

                        sender_info = extract_sender_info(msg)

                        # Extract topic_id: prefer reply_to_top_id,
                        # fallback to reply_to_msg_id when forum_topic flag is set
                        # (Telethon leaves reply_to_top_id=None for direct replies
                        # to topic root messages)
                        topic_id = None
                        if msg.reply_to:
                            topic_id = getattr(msg.reply_to, "reply_to_top_id", None)
                            if topic_id is None and getattr(msg.reply_to, "forum_topic", False):
                                topic_id = msg.reply_to.reply_to_msg_id

                        fwd_info = extract_fwd_info(msg)
                        ctype = _content_type(msg)

                        chunk.append(
                            TelegramMessage(
                                message_id=msg.id,
                                channel_id=channel_id,
                                sender_id=msg.sender_id,
                                text=msg.text or "",
                                date=msg.date,
                                reply_to_msg_id=(
                                    msg.reply_to.reply_to_msg_id
                                    if msg.reply_to
                                    else None
                                ),
                                topic_id=topic_id,
                                content_type=ctype,
                                raw_json=msg.to_dict() if msg.text else None,
                                media=extract_media_info(msg, ctype),
                                **sender_info,
                                **fwd_info,
                            )
                        )
                    break  # chunk fetched successfully
                except FloodWaitError as e:
                    last_error = e
                    wait = min(e.seconds + 5, 300)
                    log.warning(
                        "flood_wait",
                        channel_id=channel_id,
                        wait_seconds=e.seconds,
                        attempt=flood_attempt + 1,
                        fetched_so_far=len(results),
                    )
                    await asyncio.sleep(wait)
                except ValueError as e:
                    if "unsuccessful" in str(e) and flood_attempt < MAX_FLOOD_RETRIES - 1:
                        backoff = 15 * (flood_attempt + 1)
                        log.warning(
                            "iter_messages_retry",
                            channel_id=channel_id,
                            error=str(e),
                            backoff=backoff,
                            attempt=flood_attempt + 1,
                        )
                        await asyncio.sleep(backoff)
                    else:
                        raise
            else:
                # Retries exhausted. Returning [] here would be reported as
                # "channel has no messages" and mark the sync completed —
                # surface the failure so the job is retried instead.
                raise last_error or RuntimeError(
                    f"iter_messages failed for {channel_id} after {MAX_FLOOD_RETRIES} retries"
                )

            results.extend(chunk)

            if remaining is not None:
                remaining -= len(chunk)

            # Stop conditions
            if hit_date_limit or not raw_count or raw_count < batch_limit:
                break
            if remaining is not None and remaining <= 0:
                break

            # Advance offset to the oldest raw item (service ones included),
            # so a page of only service messages still moves on.
            offset_id = last_raw_id or 0

            log.info(
                "fetch_chunk_done",
                channel_id=channel_id,
                chunk=len(chunk),
                total=len(results),
            )
            await asyncio.sleep(chunk_pause)

        # Return oldest first
        results.reverse()
        log.info(
            "fetch_messages_done",
            channel_id=channel_id,
            count=len(results),
        )
        return results

    async def get_dialog_filters(self, force: bool = False) -> list[dict]:
        """Get user's Telegram folder filters (cached for 5 min).

        Returns list of {id, title, peers: [{channel_id, title, username}]}.
        """
        if (
            not force
            and self._folder_cache is not None
            and time.monotonic() - self._folder_cache_ts < self._FOLDER_CACHE_TTL
        ):
            return self._folder_cache

        from telethon.tl.functions.messages import GetDialogFiltersRequest
        from telethon.tl.types import InputPeerChannel

        try:
            result = await self._client(GetDialogFiltersRequest())
        except Exception:
            log.exception("get_dialog_filters_failed")
            return self._folder_cache or []

        folders: list[dict] = []
        # result may be a DialogFilters object or list depending on Telethon version
        filters = getattr(result, "filters", result) if not isinstance(result, list) else result
        for f in filters:
            # Accept DialogFilter and DialogFilterChatlist (shared folders)
            if not hasattr(f, "include_peers"):
                continue
            peers: list[dict] = []
            for peer in (f.include_peers or []):
                if isinstance(peer, InputPeerChannel):
                    try:
                        entity = await self._client.get_entity(peer)
                        peers.append({
                            "channel_id": entity.id,
                            "title": getattr(entity, "title", ""),
                            "username": getattr(entity, "username", "") or "",
                        })
                    except Exception:
                        log.debug("folder_peer_resolve_failed", peer=peer)
            if peers:
                title = f.title
                if not isinstance(title, str):
                    title = getattr(title, "text", None) or str(title)
                folders.append({
                    "id": f.id,
                    "title": title,
                    "peers": peers,
                })
        self._folder_cache = folders
        self._folder_cache_ts = time.monotonic()
        log.info("dialog_filters_loaded", count=len(folders))
        return folders

    async def disconnect(self) -> None:
        await self._client.disconnect()
        log.info("telethon_disconnected")
