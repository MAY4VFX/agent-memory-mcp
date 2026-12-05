"""Bot native topics mode — topics in private chat with bot.

See bot/topics.py — every message is answered where it came from:
- main thread (no message_thread_id) → reply keyboard + menu handlers
- free text in the main thread → the bot opens a new dialog topic for it
- free text in a topic → that topic's dialog with the agent, unless a menu
  flow (key name, auth code, add-source link) is waiting for it

Enable via @BotFather → bot settings → Topics.
"""

from __future__ import annotations

from aiogram import F, Router, html
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
)

import structlog

from agent_memory_mcp.bot.topics import MENU_TEXTS, drop_legacy_home_topic
from agent_memory_mcp.config import settings
from agent_memory_mcp.db.engine import async_engine
from agent_memory_mcp.memory_api.auth import create_api_key_for_user

log = structlog.get_logger(__name__)

router = Router()

# Main thread of the private chat: no topic
_MAIN = F.message_thread_id.is_(None)


def main_menu_kb(telegram_connected: bool = False) -> ReplyKeyboardMarkup:
    """Persistent reply keyboard. Shows 📱 Connect or 📡 Sources depending on auth."""
    source_btn = KeyboardButton(text="📡 Sources") if telegram_connected else KeyboardButton(text="📱 Connect Telegram")
    rows = [
        [KeyboardButton(text="💰 Balance"), source_btn],
        [KeyboardButton(text="🔑 API Keys"), KeyboardButton(text="💎 Top Up")],
        [KeyboardButton(text="📊 Usage"), KeyboardButton(text="❓ Help")],
    ]
    if telegram_connected:
        rows.append([KeyboardButton(text="🚪 Disconnect Telegram")])
    return ReplyKeyboardMarkup(
        keyboard=rows,
        resize_keyboard=True,
        is_persistent=True,
    )


@router.message(Command("start"))
async def cmd_start(message: Message):
    """Handle /start — welcome + check Telegram auth + offer API key."""
    user_id = message.from_user.id

    from agent_memory_mcp.db import queries as db_q

    from sqlalchemy import text as sa_text
    async with async_engine.begin() as conn:
        row = await conn.execute(
            sa_text("SELECT key_prefix FROM api_keys WHERE telegram_id = :tid AND is_active = true LIMIT 1"),
            {"tid": user_id},
        )
        existing_key = row.mappings().first()
        bal_row = await conn.execute(
            sa_text("SELECT points_balance FROM users WHERE telegram_id = :tid"),
            {"tid": user_id},
        )
        balance = bal_row.scalar() or 0

    # Check Telegram session
    tg_session = await db_q.get_telegram_session(async_engine, user_id)

    is_connected = bool(tg_session)

    status_parts = []
    if is_connected:
        status_parts.append("📱 Telegram: <b>connected</b> ✅")
    else:
        status_parts.append(
            "📱 Telegram: <b>not connected</b>\n"
            "Press <b>📱 Connect Telegram</b> below to get started."
        )

    await drop_legacy_home_topic(message.bot, user_id, message.chat.id)

    await message.answer(
        (
            "🧠 <b>Agent Memory MCP</b>\n\n"
            "Long-term memory for Telegram-native AI agents.\n\n"
            "We turn your chats, channels, and folders into structured "
            "persistent memory that any AI agent can use.\n\n"
            + "\n".join(status_parts) + "\n\n"
            "Use the buttons below to manage your account ⬇️\n"
            "Write a question here — each dialog gets its own topic."
        ),
        reply_markup=main_menu_kb(telegram_connected=is_connected),
    )

    # Step 2: API key
    if existing_key:
        await message.answer(
            f"🔑 API key: <code>{existing_key['key_prefix']}...</code>\n"
            f"💰 Balance: <b>{balance}</b> points",
        )
    else:
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔑 Create API Key", callback_data="create_first_key")],
        ])
        await message.answer(
            "🔑 <b>Create an API key</b> to connect your agents.\n"
            f"You'll get <b>{settings.welcome_bonus_credits}</b> bonus points.",
            reply_markup=kb,
        )


@router.callback_query(F.data == "create_first_key")
async def cb_create_first_key(callback: CallbackQuery):
    """Create first API key, show it once, then delete the message."""
    user_id = callback.from_user.id

    from sqlalchemy import text
    async with async_engine.begin() as conn:
        row = await conn.execute(
            text("SELECT id FROM api_keys WHERE telegram_id = :tid LIMIT 1"),
            {"tid": user_id},
        )
        if row.first():
            await callback.answer("Key already created!", show_alert=True)
            return

    full_key, rec = await create_api_key_for_user(
        async_engine, user_id,
        name="default",
        bonus_credits=settings.welcome_bonus_credits,
    )

    key_msg = await callback.message.edit_text(
        f"🔑 <b>Your API key:</b>\n\n"
        f"<code>{full_key}</code>\n\n"
        f"Balance: <b>{rec['credits_balance']}</b> points\n\n"
        "⚠️ <b>Copy and save it!</b> This message will be deleted in 60 seconds.",
    )
    await callback.answer()

    import asyncio
    await asyncio.sleep(60)
    try:
        await key_msg.delete()
    except Exception:
        pass


# --- Reply keyboard button handlers ---

@router.message(F.text == "💰 Balance")
async def btn_balance(message: Message):
    """Show user-level balance and recent transactions."""
    user_id = message.from_user.id
    from sqlalchemy import text as sa_text
    async with async_engine.begin() as conn:
        row = await conn.execute(
            sa_text("SELECT points_balance, total_points_spent FROM users WHERE telegram_id = :tid"),
            {"tid": user_id},
        )
        user = row.mappings().first()
        if not user:
            await message.answer("Account not found. Press /start")
            return

        rows = await conn.execute(
            sa_text("""
                SELECT amount, type, endpoint, created_at
                FROM credit_transactions
                WHERE telegram_id = :tid
                   OR api_key_id IN (SELECT id FROM api_keys WHERE telegram_id = :tid)
                ORDER BY created_at DESC LIMIT 7
            """),
            {"tid": user_id},
        )
        txs = rows.mappings().all()

    lines = [
        f"💰 <b>Balance: {user['points_balance']} points</b>",
        f"Total spent: {user['total_points_spent']} points",
        "",
        "<b>Recent:</b>",
    ]
    for tx in txs:
        sign = "+" if tx["amount"] > 0 else ""
        ep = tx.get("endpoint") or tx["type"]
        dt = tx["created_at"].strftime("%d.%m %H:%M") if tx["created_at"] else ""
        lines.append(f" {sign}{tx['amount']}  {ep}  {dt}")
    if not txs:
        lines.append(" No transactions yet")

    await message.answer("\n".join(lines))


@router.message(F.text == "📡 Sources")
async def btn_sources(message: Message):
    """Show sources: folders + standalone channels."""
    await _show_sources(message, message.from_user.id)


async def _show_sources(target, user_id: int, edit: bool = False, page: int = 0):
    """Top-level: folders as buttons + standalone channels."""
    from agent_memory_mcp.bot.keyboards import source_list_kb
    from agent_memory_mcp.db import queries as db_q
    from agent_memory_mcp.db import queries_groups as gq

    domains = await db_q.list_domains(async_engine, user_id)
    groups = await gq.list_groups(async_engine, user_id)

    # Find which domains belong to groups
    grouped_ids: set = set()
    folders = []
    for g in groups:
        members = await gq.get_group_domains(async_engine, g["id"])
        grouped_ids.update(m["id"] for m in members)
        folders.append({
            "id": g["id"],
            "name": g["name"],
            "member_count": len(members),
            "total_messages": sum(m.get("message_count", 0) for m in members),
        })

    # Standalone = pinned or not in any group
    standalone = [d for d in domains if d["id"] not in grouped_ids]

    if not domains and not groups:
        add_btn = InlineKeyboardButton(text="➕ Add Source", callback_data="src:add")
        await _send_or_edit(
            target,
            "📡 <b>Sources</b>\n\nNo sources connected yet.",
            InlineKeyboardMarkup(inline_keyboard=[[add_btn]]),
            edit,
        )
        return

    text_msg = f"📡 <b>Sources</b> ({len(domains)} channels)"
    await _send_or_edit(target, text_msg, source_list_kb(folders, standalone, page), edit)


@router.callback_query(F.data == "src:add")
async def cb_source_add(callback: CallbackQuery):
    """Open the add-source method picker (native picker / link-id / folders)."""
    from agent_memory_mcp.bot.keyboards import add_sources_kb

    await callback.answer()
    await callback.message.edit_text(
        "➕ <b>Add Source</b>\n\nChoose how to add:",
        reply_markup=add_sources_kb(),
    )


@router.callback_query(F.data.startswith("src:folder:"))
async def cb_source_folder(callback: CallbackQuery):
    """View channels inside a folder."""
    await _render_folder(callback, callback.data.split(":", 2)[2])


@router.callback_query(F.data.startswith("pg:fld:"))
async def cb_source_folder_page(callback: CallbackQuery):
    """Paginate a folder's channel list."""
    _, _, group_id, page = callback.data.split(":")
    await _render_folder(callback, group_id, int(page))


@router.callback_query(F.data.startswith("pg:src:"))
async def cb_source_list_page(callback: CallbackQuery):
    """Paginate the top-level source list."""
    await callback.answer()
    await _show_sources(
        callback.message,
        callback.from_user.id,
        edit=True,
        page=int(callback.data.split(":")[2]),
    )


async def _render_folder(callback: CallbackQuery, group_id: str, page: int = 0) -> None:
    """Render one folder — paginated, a folder can hold hundreds of channels."""
    from agent_memory_mcp.bot.keyboards import folder_view_kb
    from agent_memory_mcp.db import queries_groups as gq
    from uuid import UUID

    group = await gq.get_group(async_engine, UUID(group_id))
    if not group or group["owner_id"] != callback.from_user.id:
        await callback.answer("Folder not found.", show_alert=True)
        return

    members = await gq.get_group_domains(async_engine, UUID(group_id))
    total_msgs = sum(m.get("message_count", 0) for m in members)
    from agent_memory_mcp.bot.sync_frequency import folder_freq
    text_msg = (
        f"📁 <b>{group['name']}</b>\n\n"
        f"Channels: {len(members)}\n"
        f"Total messages: {total_msgs}\n"
        f"Sync every: {folder_freq(group, members)}"
    )

    await callback.answer()
    await _send_or_edit(
        callback.message, text_msg, folder_view_kb(group_id, members, page), edit=True
    )


async def _render_source_view(callback: CallbackQuery, source_id: str) -> None:
    """Render a single source: details + Observe Layer toggle + delete."""
    from agent_memory_mcp.db import queries as db_q
    from uuid import UUID

    domain = await db_q.get_domain(async_engine, UUID(source_id))
    if not domain or domain["owner_id"] != callback.from_user.id:
        await callback.answer("Source not found.", show_alert=True)
        return

    name = f"@{domain['channel_username']}" if domain.get("channel_username") else domain.get("display_name", "?")
    synced = domain["last_synced_at"].strftime("%d.%m %H:%M") if domain.get("last_synced_at") else "not yet"
    monitoring = bool(domain.get("monitoring"))
    from agent_memory_mcp.memory_api.media import media_ingest_on
    media_on = media_ingest_on(domain)
    from agent_memory_mcp.bot.sync_frequency import fmt_freq, fmt_next
    from agent_memory_mcp.bot.sync_progress import current_status
    sync_line, _ = await current_status(domain)

    text_msg = (
        f"📡 <b>{name}</b>\n\n"
        f"Messages: <b>{domain.get('message_count', 0)}</b>\n"
        f"Entities: {domain.get('entity_count', 0)}\n"
        f"Depth: {domain.get('sync_depth', '?')}\n"
        f"Last synced: {synced}\n"
        f"Sync every: {fmt_freq(domain.get('sync_frequency_minutes'))} · next {fmt_next(domain.get('next_sync_at'))}\n"
        f"Sync: {sync_line}\n"
        f"Observe Layer: {'✅ учитывается' if monitoring else '⬜ не учитывается'}\n"
        f"Transcribe audio: {'✅ on' if media_on else '⬜ off'}"
    )

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text=("✅" if monitoring else "⬜") + " Observe Layer",
            callback_data=f"src:mon:{source_id}",
        )],
        [InlineKeyboardButton(
            text=("✅" if media_on else "⬜") + " 🎙 Transcribe voice & video",
            callback_data=f"src:media:{source_id}",
        )],
        [InlineKeyboardButton(text="⏱ Sync every…", callback_data=f"sfreq:{source_id}")],
        [InlineKeyboardButton(text="🔄 Refresh", callback_data=f"src:view:{source_id}")],
        [InlineKeyboardButton(text="🗑 Delete", callback_data=f"src:delete:{source_id}")],
        [InlineKeyboardButton(text="⬅️ Back", callback_data="src:list")],
    ])

    try:
        await callback.message.edit_text(text_msg, reply_markup=kb)
    except TelegramBadRequest as e:
        if "not modified" not in str(e):
            raise
    await callback.answer()


@router.callback_query(F.data.startswith("src:view:"))
async def cb_source_view(callback: CallbackQuery):
    """View a single source — details + Observe Layer toggle + delete."""
    await _render_source_view(callback, callback.data.split(":", 2)[2])


@router.callback_query(F.data.startswith("src:media:"))
async def cb_source_media_ingest(callback: CallbackQuery):
    """Тумблер серверной расшифровки голосовых/кружков/видео (domains.media_ingest, #30)."""
    source_id = callback.data.split(":", 2)[2]
    from agent_memory_mcp.memory_api.media import media_ingest_on, set_media_ingest
    from agent_memory_mcp.db import queries as db_q
    from uuid import UUID

    domain = await db_q.get_domain(async_engine, UUID(source_id))
    if not domain or domain["owner_id"] != callback.from_user.id:
        await callback.answer("Source not found.", show_alert=True)
        return
    await set_media_ingest(callback.from_user.id, source_id, not media_ingest_on(domain))
    await _render_source_view(callback, source_id)


@router.callback_query(F.data.startswith("src:mon:"))
async def cb_source_monitoring(callback: CallbackQuery):
    """Тумблер «учитывать источник в Observe Layer» (domains.monitoring)."""
    source_id = callback.data.split(":", 2)[2]
    from agent_memory_mcp.db import queries as db_q
    from uuid import UUID

    domain = await db_q.get_domain(async_engine, UUID(source_id))
    if not domain or domain["owner_id"] != callback.from_user.id:
        await callback.answer("Source not found.", show_alert=True)
        return
    await db_q.update_domain(
        async_engine, UUID(source_id), monitoring=not bool(domain.get("monitoring"))
    )
    await _render_source_view(callback, source_id)


@router.callback_query(F.data == "src:list")
async def cb_source_list(callback: CallbackQuery):
    """Back to top-level source list."""
    await _show_sources(callback.message, callback.from_user.id, edit=True)
    await callback.answer()


@router.callback_query(F.data.startswith("src:delete:"))
async def cb_source_delete(callback: CallbackQuery):
    """Delete a single source."""
    source_id = callback.data.split(":", 2)[2]
    user_id = callback.from_user.id

    from agent_memory_mcp.db import queries as db_q
    from uuid import UUID

    domain = await db_q.get_domain(async_engine, UUID(source_id))
    if not domain or domain["owner_id"] != user_id:
        await callback.answer("Source not found.", show_alert=True)
        return

    await db_q.delete_domain(async_engine, UUID(source_id))
    await callback.answer(f"@{domain.get('channel_username', '?')} deleted.")
    await _show_sources(callback.message, user_id, edit=True)


@router.callback_query(F.data.startswith("src:delfolder:"))
async def cb_source_delete_folder(callback: CallbackQuery):
    """Delete all channels in a folder + the group itself."""
    group_id = callback.data.split(":", 2)[2]
    user_id = callback.from_user.id

    from agent_memory_mcp.db import queries as db_q
    from agent_memory_mcp.db import queries_groups as gq
    from uuid import UUID

    group = await gq.get_group(async_engine, UUID(group_id))
    if not group or group["owner_id"] != user_id:
        await callback.answer("Folder not found.", show_alert=True)
        return

    members = await gq.get_group_domains(async_engine, UUID(group_id))
    for m in members:
        await db_q.delete_domain(async_engine, m["id"])
    await gq.delete_group(async_engine, UUID(group_id))

    await callback.answer(f"Folder '{group['name']}' deleted ({len(members)} channels).")
    await _show_sources(callback.message, user_id, edit=True)


async def _send_or_edit(target, text: str, kb=None, edit: bool = False):
    """Helper: edit message if possible, otherwise send new."""
    if edit and hasattr(target, "edit_text"):
        try:
            await target.edit_text(text, reply_markup=kb)
            return
        except Exception:
            pass
    await target.answer(text, reply_markup=kb)


class KeyStates(StatesGroup):
    waiting_name = State()


@router.message(F.text == "🔑 API Keys")
async def btn_keys(message: Message):
    """Show API keys — just buttons with names."""
    await _show_keys(message, message.from_user.id)


async def _get_active_keys(user_id: int) -> list[dict]:
    from sqlalchemy import text as sa_text
    async with async_engine.begin() as conn:
        rows = await conn.execute(
            sa_text("""
                SELECT id, key_prefix, name, credits_balance, last_used_at
                FROM api_keys WHERE telegram_id = :tid AND is_active = true
                ORDER BY created_at
            """),
            {"tid": user_id},
        )
        return [dict(r) for r in rows.mappings().all()]


async def _show_keys(target, user_id: int, edit: bool = False):
    """Key list: buttons with key names + create button."""
    keys = await _get_active_keys(user_id)

    buttons = []
    # Key buttons in rows of 2
    row = []
    for k in keys:
        row.append(InlineKeyboardButton(
            text=f"🔑 {k['name']}",
            callback_data=f"key:view:{k['id']}",
        ))
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)

    if len(keys) < 20:
        buttons.append([InlineKeyboardButton(text="➕ Create Key", callback_data="key:create")])

    kb = InlineKeyboardMarkup(inline_keyboard=buttons)
    text_msg = f"🔑 <b>API Keys</b> ({len(keys)})" if keys else "🔑 <b>API Keys</b>\n\nNo keys yet."

    if edit and hasattr(target, "edit_text"):
        try:
            await target.edit_text(text_msg, reply_markup=kb)
        except Exception:
            await target.answer(text_msg, reply_markup=kb)
    else:
        await target.answer(text_msg, reply_markup=kb)


@router.callback_query(F.data.startswith("key:view:"))
async def cb_key_view(callback: CallbackQuery):
    """View a single key — details + delete button."""
    key_id = callback.data.split(":", 2)[2]
    user_id = callback.from_user.id

    from sqlalchemy import text as sa_text
    async with async_engine.begin() as conn:
        row = await conn.execute(
            sa_text("""
                SELECT id, key_prefix, name, credits_balance, total_credits_used,
                       created_at, last_used_at, telegram_id
                FROM api_keys WHERE id = :kid AND is_active = true
            """),
            {"kid": key_id},
        )
        k = row.mappings().first()

    if not k or k["telegram_id"] != user_id:
        await callback.answer("Key not found.", show_alert=True)
        return

    created = k["created_at"].strftime("%d.%m.%Y") if k["created_at"] else "—"
    last_used = k["last_used_at"].strftime("%d.%m %H:%M") if k.get("last_used_at") else "never"

    text_msg = (
        f"🔑 <b>{k['name']}</b>\n\n"
        f"Prefix: <code>{k['key_prefix']}...</code>\n"
        f"Balance: <b>(shared across all keys)</b>\n"
        f"Created: {created}\n"
        f"Last used: {last_used}"
    )

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🗑 Delete Key", callback_data=f"key:delete:{k['id']}")],
        [InlineKeyboardButton(text="⬅️ Back", callback_data="key:list")],
    ])

    await callback.message.edit_text(text_msg, reply_markup=kb)
    await callback.answer()


@router.callback_query(F.data == "key:list")
async def cb_key_list(callback: CallbackQuery):
    """Back to key list."""
    await _show_keys(callback.message, callback.from_user.id, edit=True)
    await callback.answer()


@router.callback_query(F.data == "key:create")
async def cb_key_create(callback: CallbackQuery, state: FSMContext):
    """Ask for key name."""
    keys = await _get_active_keys(callback.from_user.id)
    if len(keys) >= 20:
        await callback.answer("Maximum 20 keys.", show_alert=True)
        return

    await callback.message.edit_text(
        "🔑 <b>New API Key</b>\n\nEnter a name for this key:",
    )
    await state.set_state(KeyStates.waiting_name)
    await callback.answer()


@router.message(KeyStates.waiting_name, F.text)
async def on_key_name(message: Message, state: FSMContext):
    """Create key with the given name."""
    name = message.text.strip()[:32]
    if not name:
        await message.answer("Name can't be empty. Try again:")
        return

    await state.clear()
    user_id = message.from_user.id

    full_key, rec = await create_api_key_for_user(async_engine, user_id, name=name)

    key_msg = await message.answer(
        f"🔑 <b>{name}</b> created!\n\n"
        f"<code>{full_key}</code>\n\n"
        "⚠️ <b>Copy now!</b> This message deletes in 60 seconds.",
    )

    # Show updated key list
    await _show_keys(message, user_id)

    import asyncio
    await asyncio.sleep(60)
    try:
        await key_msg.delete()
    except Exception:
        pass


@router.callback_query(F.data.startswith("key:delete:"))
async def cb_key_delete(callback: CallbackQuery):
    """Deactivate an API key."""
    key_id = callback.data.split(":", 2)[2]
    user_id = callback.from_user.id

    from sqlalchemy import text as sa_text
    async with async_engine.begin() as conn:
        row = await conn.execute(
            sa_text("SELECT key_prefix, name, telegram_id FROM api_keys WHERE id = :kid"),
            {"kid": key_id},
        )
        key = row.mappings().first()
        if not key or key["telegram_id"] != user_id:
            await callback.answer("Key not found.", show_alert=True)
            return

        await conn.execute(
            sa_text("UPDATE api_keys SET is_active = false WHERE id = :kid"),
            {"kid": key_id},
        )

    await callback.answer(f"'{key['name']}' deleted.")
    await _show_keys(callback.message, user_id, edit=True)


@router.message(F.text == "📊 Usage")
async def btn_usage(message: Message):
    """Show usage statistics for user."""
    user_id = message.from_user.id
    from sqlalchemy import text as sa_text
    async with async_engine.begin() as conn:
        # Usage by endpoint — check both telegram_id and api_key_id
        rows = await conn.execute(
            sa_text("""
                SELECT endpoint, COUNT(*) as cnt, SUM(ABS(amount)) as total_pts
                FROM credit_transactions
                WHERE (telegram_id = :tid
                       OR api_key_id IN (SELECT id FROM api_keys WHERE telegram_id = :tid))
                  AND type = 'usage'
                GROUP BY endpoint ORDER BY total_pts DESC
            """),
            {"tid": user_id},
        )
        stats = rows.mappings().all()

        # User balance
        bal_row = await conn.execute(
            sa_text("SELECT points_balance FROM users WHERE telegram_id = :tid"),
            {"tid": user_id},
        )
        total_balance = bal_row.scalar() or 0

        # Total topped up
        topup_row = await conn.execute(
            sa_text("""
                SELECT SUM(amount) as total FROM credit_transactions
                WHERE (telegram_id = :tid
                       OR api_key_id IN (SELECT id FROM api_keys WHERE telegram_id = :tid))
                  AND type IN ('topup', 'bonus')
            """),
            {"tid": user_id},
        )
        total_topup = topup_row.scalar() or 0

    lines = [
        f"📊 <b>Usage</b>\n",
        f"Balance: <b>{total_balance}</b> points",
        f"Total received: {total_topup} points",
        "",
        "<b>By operation:</b>",
    ]
    total_req = 0
    total_pts = 0
    for s in stats:
        ep = s["endpoint"] or "?"
        lines.append(f"  {ep}: {s['cnt']} req ({s['total_pts']} pts)")
        total_req += s["cnt"]
        total_pts += s["total_pts"]
    if not stats:
        lines.append("  No usage yet")
    else:
        lines.append(f"\n  <b>Total: {total_req} requests, {total_pts} points spent</b>")
    await message.answer("\n".join(lines))


@router.message(F.text == "❓ Help")
@router.message(Command("help"))
async def btn_help(message: Message):
    """Show help: every menu button, then the integration guide."""
    await message.answer(
        "❓ <b>Menu buttons</b>\n\n"
        "📱 <b>Connect Telegram</b> — link your account (phone code or QR) "
        "so I can read your channels and groups\n"
        "📡 <b>Sources</b> — channels and groups I read; add, remove, set sync\n"
        "💰 <b>Balance</b> — your points\n"
        "💎 <b>Top Up</b> — buy points\n"
        "🔑 <b>API Keys</b> — keys for MCP / REST access\n"
        "📊 <b>Usage</b> — what you spent and on what\n"
        "🚪 <b>Disconnect Telegram</b> — log the bot out of your account\n"
        "❓ <b>Help</b> — this message\n\n"
        "Any other text you send starts a new chat with your memory.\n"
        "The same actions are also in the ☰ menu: /start /connect /disconnect /help\n\n"
        "❓ <b>How to connect Agent Memory MCP</b>\n\n"
        "📎 <b>MCP (Claude Desktop / Cursor):</b>\n"
        "<code>pip install agent-memory-mcp</code>\n\n"
        "📎 <b>REST API:</b>\n"
        "<code>Authorization: Bearer YOUR_API_KEY</code>\n"
        "<code>POST /api/v1/memory/search</code>\n\n"
        "📎 <b>Available MCP tools:</b>\n"
        "• search_memory — search across chat history\n"
        "• get_digest — digest for a time period\n"
        "• get_decisions — decisions and action items\n"
        "• add_source — connect a channel\n"
        "• list_sources — list connected sources\n"
        "• get_agent_context — context package for agent tasks"
    )


# --- Text in the main thread → open a new dialog topic ---

@router.message(
    _MAIN, StateFilter(None), F.text,
    ~F.text.startswith("/"), ~F.text.in_(MENU_TEXTS),
)
async def main_text_to_topic(message: Message):
    """User typed a question in the main thread → open a dialog topic and answer there.

    The filter excludes anything that belongs to a dedicated handler in a
    later router, because matching here would consume the update:
    - StateFilter(None): skip while any FSM flow is active (auth code/2FA,
      key name, add-source link) so the update reaches its state handler.
    - ~F.text.in_(MENU_TEXTS): let reply-keyboard buttons reach their
      handlers (auth "📱 Connect Telegram", wallet "💎 Top Up").
    """
    from agent_memory_mcp.bot.handlers.conversations import answer_in_topic

    text = message.text.strip()
    if not text:
        return

    try:
        topic = await message.bot.create_forum_topic(chat_id=message.chat.id, name=text[:128])
    except Exception:
        log.exception("create_forum_topic_failed")
        await message.answer(
            "Couldn't open a new topic. Write your question in a new topic instead."
        )
        return

    await message.answer(f"💬 Opened a new topic for it: <b>{html.quote(text[:100])}</b>")
    # The question itself stays in the main thread — repeat it so the topic reads on its own.
    await message.bot.send_message(
        message.chat.id, f"❓ {html.quote(text)}", message_thread_id=topic.message_thread_id
    )
    await answer_in_topic(
        message.bot, message.chat.id, topic.message_thread_id, message.from_user, text
    )
