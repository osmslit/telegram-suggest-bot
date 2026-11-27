import asyncio
import html
import json
import logging
import os
import secrets
from collections import defaultdict
from contextlib import asynccontextmanager
from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse

import asyncpg
from aiogram import Bot, Dispatcher, F, Router
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    Message, Update, InlineKeyboardMarkup, InlineKeyboardButton,
)
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import PlainTextResponse

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("suggestion-bot")

BOT_TOKEN = os.environ["BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
CHANNEL_ID = os.environ["CHANNEL_ID"]  # private channel ID, e.g. -1001234567890
OWNER_ID = int(os.environ["OWNER_ID"])
WEBHOOK_BASE_URL = os.environ["WEBHOOK_BASE_URL"].rstrip("/")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET") or secrets.token_urlsafe(32)
PORT = int(os.getenv("PORT", "10000"))

bot = Bot(BOT_TOKEN)
dp = Dispatcher()
router = Router()
dp.include_router(router)
pool: asyncpg.Pool | None = None

# Short-lived album buffer. Submitted content itself is stored in PostgreSQL.
album_buffers: dict[tuple[int, str], list[Message]] = defaultdict(list)
album_tasks: dict[tuple[int, str], asyncio.Task] = {}
album_lock = asyncio.Lock()
# Editing sessions are intentionally short-lived; a moderator can press Edit again after a restart.
edit_waiting: dict[int, int] = {}


def normalized_db_url(url: str) -> str:
    parts = urlparse(url)
    query = [(k, v) for k, v in parse_qsl(parts.query) if k not in {"sslmode", "channel_binding"}]
    return urlunparse(parts._replace(query=urlencode(query)))


async def init_db() -> None:
    global pool
    pool = await asyncpg.create_pool(
        normalized_db_url(DATABASE_URL), min_size=1, max_size=5, ssl="require"
    )
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS moderators (
                user_id BIGINT PRIMARY KEY,
                added_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS submissions (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                username TEXT,
                first_name TEXT,
                source_chat_id BIGINT NOT NULL,
                source_message_ids BIGINT[] NOT NULL,
                content_type TEXT NOT NULL,
                body_text TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                admin_previews JSONB NOT NULL DEFAULT '{}'::jsonb,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                decided_at TIMESTAMPTZ,
                decided_by BIGINT
            )
        """)
        await conn.execute("CREATE INDEX IF NOT EXISTS submissions_status_idx ON submissions(status)")
        await conn.execute("INSERT INTO moderators(user_id) VALUES($1) ON CONFLICT DO NOTHING", OWNER_ID)


async def is_admin(user_id: int) -> bool:
    assert pool
    async with pool.acquire() as conn:
        return await conn.fetchval("SELECT EXISTS(SELECT 1 FROM moderators WHERE user_id=$1)", user_id)


async def get_admins() -> list[int]:
    assert pool
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT user_id FROM moderators ORDER BY added_at")
    return [int(row["user_id"]) for row in rows]


def controls(submission_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Опубликовать", callback_data=f"approve:{submission_id}"),
         InlineKeyboardButton(text="❌ Отклонить", callback_data=f"reject:{submission_id}")],
        [InlineKeyboardButton(text="✏️ Изменить текст", callback_data=f"edit:{submission_id}")],
    ])


def author_label(username: str | None, first_name: str | None, user_id: int) -> str:
    if username:
        return f"@{html.escape(username)} (ID {user_id})"
    return f"{html.escape(first_name or 'Без имени')} (ID {user_id})"


async def create_submission(messages: list[Message]) -> None:
    assert pool
    messages.sort(key=lambda m: m.message_id)
    first = messages[0]
    user = first.from_user
    if not user:
        return
    body = next((m.caption for m in messages if m.caption), None)
    if not body and len(messages) == 1:
        body = first.text
    content_type = "album" if len(messages) > 1 else ("text" if first.text else "media")
    ids = [m.message_id for m in messages]
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            INSERT INTO submissions(user_id, username, first_name, source_chat_id,
                                    source_message_ids, content_type, body_text)
            VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id
        """, user.id, user.username, user.first_name, first.chat.id, ids, content_type, body)
    sid = int(row["id"])
    await notify_admins(sid)
    try:
        await bot.send_message(user.id, f"✅ Предложка №{sid} отправлена на модерацию. Спасибо!")
    except TelegramForbiddenError:
        pass


async def notify_admins(submission_id: int) -> None:
    assert pool
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM submissions WHERE id=$1", submission_id)
    if not row:
        return
    previews: dict[str, list[int]] = {}
    for admin_id in await get_admins():
        try:
            copied = await bot.copy_messages(
                chat_id=admin_id,
                from_chat_id=int(row["source_chat_id"]),
                message_ids=list(row["source_message_ids"]),
            )
            previews[str(admin_id)] = [int(x.message_id) for x in copied]
            async with pool.acquire() as conn:
                await conn.execute("UPDATE submissions SET admin_previews=$1::jsonb WHERE id=$2",
                                   json.dumps(previews), submission_id)
            who = author_label(row["username"], row["first_name"], int(row["user_id"]))
            text = (
                f"📨 <b>Новая предложка №{submission_id}</b>\n"
                f"👤 Автор: {who}\n"
                f"🕒 Статус: ожидает решения"
            )
            await bot.send_message(admin_id, text, reply_markup=controls(submission_id))
        except (TelegramForbiddenError, TelegramBadRequest) as exc:
            log.warning("Could not notify moderator %s: %s", admin_id, exc)


async def finish_album(key: tuple[int, str]) -> None:
    await asyncio.sleep(1.7)
    async with album_lock:
        messages = album_buffers.pop(key, [])
        album_tasks.pop(key, None)
    if messages:
        await create_submission(messages)


@router.message(CommandStart())
async def start(message: Message):
    if message.from_user and await is_admin(message.from_user.id):
        await message.answer(
            "Привет! Это панель предложки.\n\n"
            "/stats — статистика\n/mods — список модераторов\n"
            "/addmod ID — добавить модератора (только владелец)\n"
            "/delmod ID — удалить модератора (только владелец)"
        )
    else:
        await message.answer(
            "Привет! Это предложка канала. Отправь сюда фото, видео, альбом или текст.\n"
            "Мы передадим материал модераторам. Если его опубликуют или отклонят, я сообщу тебе.\n\n"
            "Пожалуйста, отправляй одну публикацию одним сообщением или одним альбомом."
        )


@router.message(Command("stats"))
async def stats(message: Message):
    if not message.from_user or not await is_admin(message.from_user.id):
        return
    assert pool
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT status, COUNT(*) AS n FROM submissions GROUP BY status")
        total = await conn.fetchval("SELECT COUNT(*) FROM submissions")
    counts = {r["status"]: int(r["n"]) for r in rows}
    await message.answer(
        "📊 <b>Статистика предложки</b>\n"
        f"Всего: <b>{total}</b>\n"
        f"⏳ На рассмотрении: <b>{counts.get('pending', 0)}</b>\n"
        f"✅ Опубликовано: <b>{counts.get('published', 0)}</b>\n"
        f"❌ Отклонено: <b>{counts.get('rejected', 0)}</b>"
    )


@router.message(Command("mods"))
async def mods(message: Message):
    if not message.from_user or not await is_admin(message.from_user.id):
        return
    admins = await get_admins()
    await message.answer("👮 Модераторы:\n" + "\n".join(f"• <code>{x}</code>" for x in admins))


@router.message(Command("addmod"))
async def addmod(message: Message):
    if not message.from_user or message.from_user.id != OWNER_ID:
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].lstrip("-").isdigit():
        await message.answer("Формат: /addmod 123456789")
        return
    new_id = int(parts[1])
    assert pool
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO moderators(user_id) VALUES($1) ON CONFLICT DO NOTHING", new_id)
    await message.answer(f"✅ Модератор <code>{new_id}</code> добавлен.")


@router.message(Command("delmod"))
async def delmod(message: Message):
    if not message.from_user or message.from_user.id != OWNER_ID:
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].lstrip("-").isdigit():
        await message.answer("Формат: /delmod 123456789")
        return
    target = int(parts[1])
    if target == OWNER_ID:
        await message.answer("Нельзя удалить владельца бота из модераторов.")
        return
    assert pool
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM moderators WHERE user_id=$1", target)
    await message.answer(f"✅ Модератор <code>{target}</code> удалён.")


@router.callback_query(F.data.startswith(("approve:", "reject:", "edit:")))
async def moderation_callback(callback):
    if not callback.from_user or not await is_admin(callback.from_user.id):
        await callback.answer("У тебя нет прав модератора.", show_alert=True)
        return
    action, raw_id = callback.data.split(":", 1)
    sid = int(raw_id)
    assert pool
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM submissions WHERE id=$1", sid)
    if not row:
        await callback.answer("Предложка не найдена.", show_alert=True)
        return
    if row["status"] != "pending":
        await callback.answer("Эта предложка уже обработана.", show_alert=True)
        return

    if action == "edit":
        edit_waiting[callback.from_user.id] = sid
        await callback.answer()
        await callback.message.answer(
            f"✏️ Отправь следующим сообщением новый текст/подпись для предложки №{sid}.\n"
            "Для удаления подписи отправь команду /clearcaption."
        )
        return

    # Claim the item first, so two moderators cannot publish/reject it simultaneously.
    new_status = "processing"
    async with pool.acquire() as conn:
        claimed = await conn.fetchval(
            "UPDATE submissions SET status=$1 WHERE id=$2 AND status='pending' RETURNING id",
            new_status, sid
        )
    if not claimed:
        await callback.answer("Кто-то уже обрабатывает эту предложку.", show_alert=True)
        return

    try:
        if action == "approve":
            previews = row["admin_previews"] or {}
            if isinstance(previews, str):
                previews = json.loads(previews)
            ids = previews.get(str(callback.from_user.id), [])
            if not ids:
                raise RuntimeError("Для этого модератора не найдена копия материала")
            await bot.copy_messages(chat_id=CHANNEL_ID, from_chat_id=callback.from_user.id,
                                    message_ids=[int(x) for x in ids])
            final_status = "published"
            user_text = f"✅ Твоя предложка №{sid} опубликована в канале!"
            await callback.answer("Опубликовано!")
        else:
            final_status = "rejected"
            user_text = f"❌ Твоя предложка №{sid} отклонена модераторами. Спасибо за участие!"
            await callback.answer("Отклонено.")
        async with pool.acquire() as conn:
            await conn.execute("""UPDATE submissions SET status=$1, decided_at=NOW(), decided_by=$2
                                  WHERE id=$3""", final_status, callback.from_user.id, sid)
        try:
            await bot.send_message(int(row["user_id"]), user_text)
        except TelegramForbiddenError:
            pass
        await callback.message.edit_text(
            f"{'✅ Опубликовано' if final_status == 'published' else '❌ Отклонено'} — предложка №{sid}\n"
            f"Модератор: {callback.from_user.full_name}", reply_markup=None
        )
    except Exception as exc:
        log.exception("Moderation action failed for submission %s", sid)
        async with pool.acquire() as conn:
            await conn.execute("UPDATE submissions SET status='pending' WHERE id=$1", sid)
        await callback.answer(f"Не удалось выполнить действие: {str(exc)[:150]}", show_alert=True)


@router.message(F.chat.type == "private")
async def private_messages(message: Message):
    if not message.from_user:
        return
    uid = message.from_user.id

    # An admin's next message after pressing Edit becomes the new caption/text.
    if uid in edit_waiting:
        sid = edit_waiting.pop(uid)
        new_text = None if message.text == "/clearcaption" else (message.text or message.caption)
        if new_text is None and message.text != "/clearcaption":
            await message.answer("Пришли текстовым сообщением новый текст или /clearcaption.")
            edit_waiting[uid] = sid
            return
        assert pool
        async with pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM submissions WHERE id=$1 AND status='pending'", sid)
        if not row:
            await message.answer("Эта предложка уже обработана или не найдена.")
            return
        previews = row["admin_previews"] or {}
        if isinstance(previews, str):
            previews = json.loads(previews)
        ids = previews.get(str(uid), [])
        if not ids:
            await message.answer("Не нашёл копию материала для редактирования.")
            return
        try:
            first_preview = int(ids[0])
            if row["content_type"] == "text":
                if new_text is None:
                    await message.answer("У текстовой публикации нельзя удалить весь текст. Отправь новый текст.")
                    edit_waiting[uid] = sid
                    return
                await bot.edit_message_text(new_text, chat_id=uid, message_id=first_preview)
            else:
                await bot.edit_message_caption(new_text or "", chat_id=uid, message_id=first_preview)
            async with pool.acquire() as conn:
                await conn.execute("UPDATE submissions SET body_text=$1 WHERE id=$2", new_text, sid)
            await message.answer(f"✅ Текст предложки №{sid} обновлён. Теперь можно публиковать.")
        except TelegramBadRequest as exc:
            await message.answer(f"Не получилось изменить текст: {html.escape(str(exc))}")
        return

    if await is_admin(uid):
        # Do not turn ordinary moderator chat messages into submissions.
        await message.answer("Для управления используй кнопки под карточками предложек или команды /stats и /mods.")
        return

    if message.media_group_id:
        key = (message.chat.id, str(message.media_group_id))
        async with album_lock:
            album_buffers[key].append(message)
            old = album_tasks.get(key)
            if old:
                old.cancel()
            album_tasks[key] = asyncio.create_task(finish_album(key))
        return

    if message.text or message.photo or message.video or message.document or message.animation or message.audio or message.voice:
        await create_submission([message])
    else:
        await message.answer("Пока я принимаю текст, фото, видео, GIF, документы, аудио и альбомы.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    await bot.set_webhook(
        url=f"{WEBHOOK_BASE_URL}/telegram/{WEBHOOK_SECRET}",
        secret_token=WEBHOOK_SECRET,
        allowed_updates=dp.resolve_used_update_types(),
        drop_pending_updates=False,
    )
    log.info("Webhook configured")
    yield
    await bot.delete_webhook()
    if pool:
        await pool.close()
    await bot.session.close()


app = FastAPI(title="Telegram Suggestion Bot", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/telegram/{secret}")
async def telegram_webhook(secret: str, request: Request):
    if not secrets.compare_digest(secret, WEBHOOK_SECRET):
        raise HTTPException(status_code=403, detail="Forbidden")
    if request.headers.get("X-Telegram-Bot-Api-Secret-Token") != WEBHOOK_SECRET:
        raise HTTPException(status_code=403, detail="Forbidden")
    payload = await request.json()
    update = Update.model_validate(payload, context={"bot": bot})
    await dp.feed_update(bot, update)
    return PlainTextResponse("ok")
