"""Telegram account authorization via Telethon (multi-user sessions).

Flow:
1. User presses "📱 Connect Telegram" → request_contact button
2. User shares contact → bot gets phone number automatically
3. Telethon sends code to user's Telegram
4. User enters code in chat
5. (Optional) 2FA password
6. Session saved encrypted to DB

Alternative to 2–4: "🔳 Log in with QR" — the bot shows a QR, the user scans it
in Telegram → Settings → Devices → Link Desktop Device. No login code message
is involved, so it works when Telegram reports "code sent" but never delivers.
"""

from __future__ import annotations

import asyncio
import io

import segno
import structlog
from aiogram import F, Router
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
)
from telethon import TelegramClient
from telethon.errors import (
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession

from agent_memory_mcp.collector.encryption import hash_phone
from agent_memory_mcp.collector.pool import CollectorPool
from agent_memory_mcp.config import settings
from agent_memory_mcp.db import queries as db_q
from agent_memory_mcp.db.engine import async_engine

log = structlog.get_logger(__name__)

router = Router()

# Where Telegram delivered the login code (auth.SentCode.type) — said to the
# user, so "code sent but nothing came" can be told apart from a wrong place.
_CODE_DELIVERY = {
    "SentCodeTypeApp": (
        "Look in the <b>Telegram</b> service chat (blue check) "
        "on any device where you are logged in — not in SMS."
    ),
    "SentCodeTypeSms": "It was sent by <b>SMS</b>.",
    "SentCodeTypeFirebaseSms": "It was sent by <b>SMS</b>.",
    "SentCodeTypeSmsWord": "It was sent by <b>SMS</b>.",
    "SentCodeTypeSmsPhrase": "It was sent by <b>SMS</b>.",
    "SentCodeTypeEmailCode": "It was sent to your <b>login email</b>.",
    "SentCodeTypeFragmentSms": "It was sent via <b>Fragment</b> (fragment.com).",
    "SentCodeTypeCall": "Telegram will <b>call</b> you and dictate it.",
    "SentCodeTypeFlashCall": "It comes as a <b>missed call</b> number.",
    "SentCodeTypeMissedCall": "It is the last digits of a <b>missed call</b> number.",
}


QR_BUTTON = "🔳 Log in with QR"
QR_TOTAL_SECONDS = 180  # QR tokens live ~30 s; we refresh them for this long

# Running QR-login waits, one per Telegram user (a new attempt cancels the old).
_qr_tasks: dict[int, asyncio.Task] = {}


class AuthStates(StatesGroup):
    waiting_contact = State()
    waiting_code = State()
    waiting_2fa = State()
    waiting_qr = State()


def _new_client(session_string: str = "") -> TelegramClient:
    proxy = None
    if settings.telegram_proxy:
        from python_socks import ProxyType
        url = settings.telegram_proxy
        host = url.split("://")[1].split(":")[0]
        port = int(url.split(":")[-1])
        proxy = (ProxyType.SOCKS5, host, port)
    return TelegramClient(
        StringSession(session_string),
        settings.telegram_api_id,
        settings.telegram_api_hash,
        proxy=proxy,
    )


def _cancel_qr(user_id: int) -> None:
    task = _qr_tasks.pop(user_id, None)
    if task and not task.done():
        task.cancel()


async def _start_auth_flow(message: Message, state: FSMContext) -> None:
    """Common auth flow entry: show contact sharing keyboard."""
    session = await db_q.get_telegram_session(async_engine, message.from_user.id if hasattr(message, 'from_user') else 0)
    if session:
        from agent_memory_mcp.bot.handlers.forum import main_menu_kb
        await message.answer(
            "📱 Telegram already connected! ✅",
            reply_markup=main_menu_kb(telegram_connected=True),
        )
        return

    _cancel_qr(message.chat.id)
    kb = ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📱 Share Contact", request_contact=True)],
            [KeyboardButton(text=QR_BUTTON)],
            [KeyboardButton(text="❌ Cancel")],
        ],
        resize_keyboard=True,
        one_time_keyboard=True,
    )
    await message.answer(
        "📱 <b>Connect your Telegram account</b>\n\n"
        "This lets me read your channels and groups.\n"
        "Press the button below to share your phone number,\n"
        "or log in with a QR code from another device (no code message needed):",
        reply_markup=kb,
    )
    await state.set_state(AuthStates.waiting_contact)


@router.message(Command("connect"))
async def cmd_connect_telegram(message: Message, state: FSMContext):
    """/connect command — start (or restart) Telegram auth flow.

    Works even when the persistent reply keyboard is stale (e.g. the session
    was revoked server-side but the chat still shows the old "Sources" button).
    """
    await _start_auth_flow(message, state)


@router.message(F.text == "📱 Connect Telegram")
async def btn_connect_telegram(message: Message, state: FSMContext):
    """Reply keyboard button — start Telegram auth flow."""
    await _start_auth_flow(message, state)


@router.callback_query(F.data == "connect_telegram")
async def cb_connect_telegram(callback: CallbackQuery, state: FSMContext):
    """Inline button — start Telegram auth flow."""
    await _start_auth_flow(callback.message, state)
    await callback.answer()


@router.message(AuthStates.waiting_contact, F.text == "❌ Cancel")
async def cancel_auth(message: Message, state: FSMContext):
    """Cancel auth flow."""
    from agent_memory_mcp.bot.handlers.forum import main_menu_kb
    await state.clear()
    await message.answer("Cancelled.", reply_markup=main_menu_kb())


@router.message(AuthStates.waiting_contact, F.contact)
async def on_contact_shared(message: Message, state: FSMContext):
    """User shared contact — start Telethon auth with phone number."""
    contact = message.contact
    phone = contact.phone_number
    if not phone.startswith("+"):
        phone = f"+{phone}"

    from agent_memory_mcp.bot.handlers.forum import main_menu_kb
    await message.answer(
        "📲 Sending verification code to your Telegram...",
        reply_markup=main_menu_kb(),
    )

    # Create temporary Telethon client for auth
    proxy = None
    if settings.telegram_proxy:
        from python_socks import ProxyType
        url = settings.telegram_proxy
        host = url.split("://")[1].split(":")[0]
        port = int(url.split(":")[-1])
        proxy = (ProxyType.SOCKS5, host, port)

    client = TelegramClient(
        StringSession(),
        settings.telegram_api_id,
        settings.telegram_api_hash,
        proxy=proxy,
    )

    try:
        await client.connect()
        result = await client.send_code_request(phone)
    except Exception as e:
        log.exception("send_code_failed", phone_hash=hash_phone(phone))
        await message.answer(f"❌ Failed to send code: {e}")
        await state.clear()
        try:
            await client.disconnect()
        except Exception:
            pass
        return

    # Store client and phone in FSM for next step
    # We store the session string so we can reconnect if needed
    session_string = client.session.save()
    await state.update_data(
        phone=phone,
        phone_code_hash=result.phone_code_hash,
        session_string=session_string,
    )

    # Disconnect temporary client — we'll reconnect when code arrives
    try:
        await client.disconnect()
    except Exception:
        pass

    code_type = type(getattr(result, "type", None)).__name__
    next_type = type(getattr(result, "next_type", None)).__name__
    log.info(
        "send_code_ok",
        phone_hash=hash_phone(phone),
        code_type=code_type,
        next_type=next_type,
        timeout=getattr(result, "timeout", None),
    )

    if code_type == "SentCodeTypeSetUpEmailRequired":
        await message.answer(
            "⚠️ Telegram did not send a code: it requires a login email "
            "on your account first.\n\n"
            "Open Telegram → Settings → Privacy and Security → Login Email, "
            "set it up, then press /start again."
        )
        await state.clear()
        return

    where = _CODE_DELIVERY.get(code_type, "Check your Telegram notifications.")
    await message.answer(
        f"✅ Code sent! {where}\n\n"
        "⚠️ <b>IMPORTANT:</b> Enter the code <b>in reverse order</b>!\n"
        "Example: if you got <code>12345</code>, type <code>54321</code>\n\n"
        "This prevents Telegram from blocking the login.\n\n"
        f"No code? Send /connect and choose <b>{QR_BUTTON}</b>.",
    )
    await state.set_state(AuthStates.waiting_code)


@router.message(AuthStates.waiting_code, F.text)
async def on_code_entered(message: Message, state: FSMContext, collector_pool: CollectorPool):
    """User entered verification code (reversed to avoid Telegram anti-phishing)."""
    raw = message.text.strip().replace(" ", "").replace("-", "")
    if not raw.isdigit():
        await message.answer("Enter the numeric code <b>in reverse order</b>:")
        return

    # Reverse the code back to original
    code = raw[::-1]

    # Delete the message with the code immediately
    try:
        await message.delete()
    except Exception:
        pass

    data = await state.get_data()
    phone = data["phone"]
    phone_code_hash = data["phone_code_hash"]
    session_string = data["session_string"]

    # Reconnect with the session from send_code_request
    proxy = None
    if settings.telegram_proxy:
        from python_socks import ProxyType
        url = settings.telegram_proxy
        host = url.split("://")[1].split(":")[0]
        port = int(url.split(":")[-1])
        proxy = (ProxyType.SOCKS5, host, port)

    client = TelegramClient(
        StringSession(session_string),
        settings.telegram_api_id,
        settings.telegram_api_hash,
        proxy=proxy,
    )

    try:
        await client.connect()
        await client.sign_in(phone, code, phone_code_hash=phone_code_hash)
    except PhoneCodeInvalidError:
        try:
            await client.disconnect()
        except Exception:
            pass
        await message.answer("❌ Invalid code. Try again:")
        return
    except PhoneCodeExpiredError:
        try:
            await client.disconnect()
        except Exception:
            pass
        await state.clear()
        await message.answer("❌ Code expired. Please start over with /connect")
        return
    except SessionPasswordNeededError:
        # 2FA required — save updated session and ask for password
        updated_session = client.session.save()
        await state.update_data(session_string=updated_session)
        try:
            await client.disconnect()
        except Exception:
            pass
        await message.answer(
            "🔐 Two-factor authentication enabled.\n"
            "Enter your 2FA password:"
        )
        await state.set_state(AuthStates.waiting_2fa)
        return
    except Exception as e:
        log.exception("sign_in_failed", telegram_id=message.from_user.id)
        try:
            await client.disconnect()
        except Exception:
            pass
        await state.clear()
        await message.answer(f"❌ Auth failed: {e}")
        return

    # Success — save session
    final_session = client.session.save()
    try:
        await client.disconnect()
    except Exception:
        pass

    await collector_pool.save_session(message.from_user.id, final_session, phone)
    await state.clear()

    from agent_memory_mcp.bot.handlers.forum import main_menu_kb
    await message.answer(
        "✅ <b>Telegram connected!</b>\n\n"
        "Now I can read your channels and groups.\n"
        "Add a source: press 📡 Sources or use MCP add_source tool.",
        reply_markup=main_menu_kb(telegram_connected=True),
    )


@router.message(AuthStates.waiting_2fa, F.text)
async def on_2fa_entered(message: Message, state: FSMContext, collector_pool: CollectorPool):
    """User entered 2FA password."""
    password = message.text.strip()
    # Delete the password message immediately — before any branch that could
    # return early (e.g. wrong password), so it never lingers in the chat.
    try:
        await message.delete()
    except Exception:
        pass
    data = await state.get_data()
    phone = data.get("phone")  # None after QR login
    session_string = data["session_string"]

    proxy = None
    if settings.telegram_proxy:
        from python_socks import ProxyType
        url = settings.telegram_proxy
        host = url.split("://")[1].split(":")[0]
        port = int(url.split(":")[-1])
        proxy = (ProxyType.SOCKS5, host, port)

    client = TelegramClient(
        StringSession(session_string),
        settings.telegram_api_id,
        settings.telegram_api_hash,
        proxy=proxy,
    )

    try:
        await client.connect()
        await client.sign_in(password=password)
        if not phone:
            me = await client.get_me()
            phone = f"+{me.phone}" if me and me.phone else None
    except Exception as e:
        try:
            await client.disconnect()
        except Exception:
            pass
        await message.answer(f"❌ Wrong password: {e}\nTry again:")
        return

    final_session = client.session.save()
    try:
        await client.disconnect()
    except Exception:
        pass

    await collector_pool.save_session(message.from_user.id, final_session, phone)
    await state.clear()

    from agent_memory_mcp.bot.handlers.forum import main_menu_kb
    await message.answer(
        "✅ <b>Telegram connected!</b>\n\n"
        "Now I can read your channels and groups.\n"
        "Add a source: press 📡 Sources or use MCP add_source tool.",
        reply_markup=main_menu_kb(telegram_connected=True),
    )


@router.message(AuthStates.waiting_contact, F.text == QR_BUTTON)
async def on_qr_login(message: Message, state: FSMContext, collector_pool: CollectorPool):
    """Log in by QR instead of a login code."""
    from agent_memory_mcp.bot.handlers.forum import main_menu_kb
    user_id = message.from_user.id
    _cancel_qr(user_id)
    await state.set_state(AuthStates.waiting_qr)
    await message.answer(
        "🔳 <b>Log in with QR</b>\n\n"
        "On your phone: Telegram → Settings → Devices → "
        "<b>Link Desktop Device</b>, then scan the code below.\n"
        "The code refreshes itself for 3 minutes.",
        reply_markup=main_menu_kb(),
    )
    _qr_tasks[user_id] = asyncio.create_task(
        _run_qr_login(message, state, collector_pool)
    )


async def _send_qr(message: Message, url: str, previous: Message | None) -> Message:
    buf = io.BytesIO()
    segno.make(url, error="m").save(buf, kind="png", scale=8, border=2)
    sent = await message.answer_photo(
        BufferedInputFile(buf.getvalue(), filename="login-qr.png"),
    )
    if previous is not None:
        try:
            await previous.delete()
        except Exception:
            pass
    return sent


async def _run_qr_login(message: Message, state: FSMContext, collector_pool: CollectorPool) -> None:
    from agent_memory_mcp.bot.handlers.forum import main_menu_kb
    user_id = message.from_user.id
    loop = asyncio.get_running_loop()
    deadline = loop.time() + QR_TOTAL_SECONDS
    client = _new_client()
    photo: Message | None = None
    try:
        await client.connect()
        qr = await client.qr_login()
        while True:
            photo = await _send_qr(message, qr.url, photo)
            left = deadline - loop.time()
            ttl = (qr.expires - qr.expires.now(qr.expires.tzinfo)).total_seconds()
            try:
                await qr.wait(timeout=max(1.0, min(left, ttl)))
                break
            except asyncio.TimeoutError:
                if loop.time() >= deadline:
                    await state.clear()
                    await message.answer(
                        "⌛ QR expired. Send /connect to try again.",
                        reply_markup=main_menu_kb(),
                    )
                    return
                await qr.recreate()

        me = await client.get_me()
        phone = f"+{me.phone}" if me and me.phone else None
        final_session = client.session.save()
    except SessionPasswordNeededError:
        await state.update_data(session_string=client.session.save(), phone=None)
        await state.set_state(AuthStates.waiting_2fa)
        await message.answer(
            "🔐 Two-factor authentication enabled.\nEnter your 2FA password:"
        )
        log.info("qr_login_2fa", telegram_id=user_id)
        return
    except asyncio.CancelledError:
        raise
    except Exception as e:
        log.exception("qr_login_failed", telegram_id=user_id)
        await state.clear()
        await message.answer(f"❌ QR login failed: {e}", reply_markup=main_menu_kb())
        return
    finally:
        if photo is not None:
            try:
                await photo.delete()
            except Exception:
                pass
        try:
            await client.disconnect()
        except Exception:
            pass
        if _qr_tasks.get(user_id) is asyncio.current_task():
            _qr_tasks.pop(user_id, None)

    await collector_pool.save_session(user_id, final_session, phone)
    await state.clear()
    log.info("qr_login_ok", telegram_id=user_id)
    await message.answer(
        "✅ <b>Telegram connected!</b>\n\n"
        "Now I can read your channels and groups.\n"
        "Add a source: press 📡 Sources or use MCP add_source tool.",
        reply_markup=main_menu_kb(telegram_connected=True),
    )


DISCONNECT_BUTTON = "🚪 Disconnect Telegram"


@router.message(F.text == DISCONNECT_BUTTON)
@router.message(Command("disconnect"))
async def btn_disconnect_telegram(message: Message, state: FSMContext):
    """Ask before logging the bot out of the user's Telegram account."""
    await state.clear()
    _cancel_qr(message.from_user.id)
    session = await db_q.get_telegram_session(async_engine, message.from_user.id)
    if not session:
        from agent_memory_mcp.bot.handlers.forum import main_menu_kb
        await message.answer("Telegram is not connected.", reply_markup=main_menu_kb())
        return
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🚪 Yes, disconnect", callback_data="tg_logout:yes"),
        InlineKeyboardButton(text="Cancel", callback_data="tg_logout:no"),
    ]])
    await message.answer(
        "Disconnect your Telegram account?\n\n"
        "I will log out of it (the session disappears from Settings → Devices) "
        "and stop reading your channels. Already collected memory stays.",
        reply_markup=kb,
    )


@router.callback_query(F.data.startswith("tg_logout:"))
async def cb_disconnect_telegram(callback: CallbackQuery, collector_pool: CollectorPool):
    from agent_memory_mcp.bot.handlers.forum import main_menu_kb
    if callback.data == "tg_logout:no":
        await callback.message.edit_text("Cancelled.")
        await callback.answer()
        return
    user_id = callback.from_user.id
    await collector_pool.remove_session(user_id, log_out=True)
    log.info("telegram_disconnected", telegram_id=user_id)
    await callback.message.edit_text("🚪 Telegram disconnected.")
    await callback.message.answer(
        "Press 📱 Connect Telegram to link an account again.",
        reply_markup=main_menu_kb(telegram_connected=False),
    )
    await callback.answer()
