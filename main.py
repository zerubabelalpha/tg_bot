"""
Habit Tracker Telegram Bot  –  Daily Task Flow
===============================================

Daily cycle (every day, forever):
  08:00  Morning push  → asks user to type today's tasks
  21:00  Evening check-in → tick completed tasks → write journal

Weekly cycle (automatic):
  Sunday 21:30  → full week report sent automatically
  Monday 08:00  → fresh week greeting + morning prompt

Data is stored in Postgres and never deleted.
Users can browse history, read journals, and download everything.

Commands
--------
/start     – register
/tasks     – manually set / replace today's tasks
/mystats   – this week's progress
/history   – past week stats (dropdown)
/journals  – read any journal entry (dropdown)
/download  – export all data as a text file
"""

import io
import logging
import os
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

import asyncpg
import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.routing import Route
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    ConversationHandler,
    MessageHandler,
    filters,
)

# ─────────────────────────────────────────────────────────────
#  Logging
# ─────────────────────────────────────────────────────────────
logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────
#  Config
# ─────────────────────────────────────────────────────────────
BOT_TOKEN      = os.environ["BOT_TOKEN"]
WEBHOOK_URL    = os.environ["WEBHOOK_URL"]
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "change-me-in-prod")
WEBHOOK_PATH   = "/telegram"
DATABASE_URL   = os.environ.get("DATABASE_URL", "")

# Base URL of this server for self-pinging (strip trailing slash).
# Defaults to everything before "/telegram" in WEBHOOK_URL.
_default_self = WEBHOOK_URL.removesuffix("/telegram").rstrip("/")
SELF_URL = os.environ.get("SELF_URL", _default_self)

# Conversation states
AWAITING_TASKS   = 1
AWAITING_JOURNAL = 2
CONFIRM_CLEAR    = 10

# ─────────────────────────────────────────────────────────────
#  Globals
# ─────────────────────────────────────────────────────────────
db_pool: asyncpg.Pool | None = None
scheduler = AsyncIOScheduler(timezone="UTC")
application = Application.builder().token(BOT_TOKEN).build()


# ─────────────────────────────────────────────────────────────
#  Database schema
# ─────────────────────────────────────────────────────────────
async def db_setup():
    async with db_pool.acquire() as c:
        await c.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id    BIGINT PRIMARY KEY,
            username   TEXT,
            first_name TEXT,
            created_at TIMESTAMPTZ DEFAULT NOW()
        );

        -- One row per task per day per user
        CREATE TABLE IF NOT EXISTS daily_tasks (
            id           SERIAL PRIMARY KEY,
            user_id      BIGINT  REFERENCES users(user_id),
            task_date    DATE    NOT NULL,
            title        TEXT    NOT NULL,
            position     INT     NOT NULL,
            done         BOOLEAN DEFAULT FALSE,
            UNIQUE(user_id, task_date, position)
        );

        -- One journal entry per user per day
        CREATE TABLE IF NOT EXISTS journals (
            id           SERIAL PRIMARY KEY,
            user_id      BIGINT  REFERENCES users(user_id),
            journal_date DATE    NOT NULL,
            week_start   DATE    NOT NULL,
            entry        TEXT    NOT NULL,
            created_at   TIMESTAMPTZ DEFAULT NOW(),
            UNIQUE(user_id, journal_date)
        );
        """)


# ─────────────────────────────────────────────────────────────
#  Helpers
# ─────────────────────────────────────────────────────────────
def week_monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


def progress_bar(done: int, total: int, length: int = 10) -> str:
    if total == 0:
        return "▱" * length + "   –"
    filled = round((done / total) * length)
    pct    = round((done / total) * 100)
    return "▰" * filled + "▱" * (length - filled) + f"   {pct}%"


async def get_today_tasks(conn, user_id: int, day: date):
    return await conn.fetch(
        "SELECT id, title, position, done FROM daily_tasks "
        "WHERE user_id=$1 AND task_date=$2 ORDER BY position",
        user_id, day,
    )


def task_checkin_keyboard(tasks, day: date) -> InlineKeyboardMarkup:
    rows = []
    for t in tasks:
        mark = "✅" if t["done"] else "⬜"
        rows.append([InlineKeyboardButton(
            f"{mark}  {t['title']}",
            callback_data=f"tick|{t['id']}|{day.isoformat()}",
        )])
    rows.append([InlineKeyboardButton(
        "💾  Save & Write Journal",
        callback_data=f"save|{day.isoformat()}",
    )])
    return InlineKeyboardMarkup(rows)


# ─────────────────────────────────────────────────────────────
#  /start
# ─────────────────────────────────────────────────────────────
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    async with db_pool.acquire() as c:
        existing = await c.fetchrow(
            "SELECT user_id FROM users WHERE user_id=$1", user.id
        )
        if existing:
            await update.message.reply_text(
                "✅ You're already registered!\n\n"
                "Use /tasks to set today's tasks, or /mystats to check your progress.",
            )
            return
        await c.execute(
            """
            INSERT INTO users(user_id, username, first_name)
            VALUES($1,$2,$3)
            ON CONFLICT(user_id) DO NOTHING
            """,
            user.id, user.username, user.first_name,
        )
    # schedule jobs for this new user
    _add_user_jobs(user.id)

    await update.message.reply_text(
        f"👋 Hey *{user.first_name}!* Welcome to your *Daily Habit Tracker*.\n\n"
        "Here's how it works:\n\n"
        "🌅 *Every morning at 8 AM* I'll ask you to set your tasks for the day.\n"
        "🌙 *Every evening at 9 PM* I'll check in — you tick what you completed "
        "and write a short journal entry.\n"
        "📊 *Every Sunday evening* I send you a full weekly report.\n"
        "🔄 Then a fresh week begins on Monday — automatically, forever.\n\n"
        "Your data is always saved. You can browse it anytime.\n\n"
        "Commands:\n"
        "• /tasks – set or update today's tasks now\n"
        "• /mystats – this week's progress\n"
        "• /history – past weeks\n"
        "• /journals – read your journals\n"
        "• /download – export everything\n\n"
        "I'll ping you at *8 AM* tomorrow! 🚀",
        parse_mode="Markdown",
    )


# ─────────────────────────────────────────────────────────────
#  Morning push  (08:00 UTC, also entry-point for /tasks)
# ─────────────────────────────────────────────────────────────
async def morning_push(user_id: int):
    today     = date.today()
    day_name  = today.strftime("%A")
    is_monday = today.weekday() == 0

    day_emojis = {
        "Monday": "🌱", "Tuesday": "🔥", "Wednesday": "💪",
        "Thursday": "⚡", "Friday": "🎯", "Saturday": "🌟", "Sunday": "☀️",
    }
    emoji = day_emojis.get(day_name, "📅")

    # Check if tasks were already set today
    async with db_pool.acquire() as c:
        existing = await get_today_tasks(c, user_id, today)

    if is_monday:
        greeting = (
            f"{emoji} *Good morning — it's a brand new week!*\n\n"
            "A fresh start. What do you want to accomplish today?\n\n"
        )
    else:
        greeting = f"{emoji} *Good morning!* It's *{day_name}*.\n\n"

    if existing:
        # Already set — just remind them
        bullets = "\n".join(f"  {t['position']}. {t['title']}" for t in existing)
        text = (
            f"{greeting}"
            f"Your tasks for today are already set:\n\n{bullets}\n\n"
            "I'll check in tonight at *9 PM* 🌙\n"
            "_Use /tasks to change them._"
        )
        try:
            await application.bot.send_message(
                chat_id=user_id, text=text, parse_mode="Markdown"
            )
        except Exception as e:
            logger.warning(f"morning_push (existing) failed for {user_id}: {e}")
    else:
        text = (
            f"{greeting}"
            "What are your tasks for today?\n\n"
            "_Send up to 7 tasks, one per line. Example:_\n\n"
            "`Finish project report\nGym session\nCall mom\nRead 30 pages`"
        )
        try:
            msg = await application.bot.send_message(
                chat_id=user_id, text=text, parse_mode="Markdown"
            )
            # Store that we're waiting for tasks from this user
            # We use bot_data as a shared in-memory flag
            application.bot_data.setdefault("awaiting_tasks", set()).add(user_id)
        except Exception as e:
            logger.warning(f"morning_push failed for {user_id}: {e}")


async def cmd_tasks(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Manual trigger: /tasks — lets user set/replace today's tasks any time."""
    today = date.today()
    async with db_pool.acquire() as c:
        existing = await get_today_tasks(c, update.effective_user.id, today)

    if existing:
        bullets = "\n".join(f"  {t['position']}. {t['title']}" for t in existing)
        await update.message.reply_text(
            f"📋 Today's current tasks:\n\n{bullets}\n\n"
            "Send a new list to *replace* them, or /cancel to keep these.\n"
            "_One task per line, up to 7._",
            parse_mode="Markdown",
        )
    else:
        await update.message.reply_text(
            "📝 What are your tasks for today?\n\n"
            "_Send up to 7 tasks, one per line._",
            parse_mode="Markdown",
        )
    return AWAITING_TASKS


async def tasks_received(update: Update, context: ContextTypes.DEFAULT_TYPE):
    raw = update.message.text.strip()
    if not raw:
        await update.message.reply_text("❌ Message is empty. Send at least one task.")
        return AWAITING_TASKS

    lines = [l.strip() for l in raw.splitlines() if l.strip()]
    if not lines:
        await update.message.reply_text("❌ I didn't catch any tasks. Try again or /cancel.")
        return AWAITING_TASKS

    # Validate word count per task (max 50 words)
    too_long = [l for l in lines if len(l.split()) > 50]
    if too_long:
        culprit = too_long[0][:60] + ("…" if len(too_long[0]) > 60 else "")
        await update.message.reply_text(
            f"❌ Each task must be *50 words or fewer*.\n\n"
            f"This one is too long:\n_{culprit}_\n\n"
            "Please shorten it and try again.",
            parse_mode="Markdown",
        )
        return AWAITING_TASKS

    lines    = lines[:7]
    user_id  = update.effective_user.id
    today    = date.today()

    async with db_pool.acquire() as c:
        # Wipe today's existing tasks first
        await c.execute(
            "DELETE FROM daily_tasks WHERE user_id=$1 AND task_date=$2",
            user_id, today,
        )
        for pos, title in enumerate(lines, 1):
            await c.execute(
                "INSERT INTO daily_tasks(user_id, task_date, title, position) "
                "VALUES($1,$2,$3,$4)",
                user_id, today, title, pos,
            )

    # Remove from "awaiting_tasks" set if it was a morning-push reply
    application.bot_data.get("awaiting_tasks", set()).discard(user_id)

    bullets = "\n".join(f"  {i+1}. t" for i, t in enumerate(lines))
    bullets = "\n".join(f"  {i+1}. {t}" for i, t in enumerate(lines))
    await update.message.reply_text(
        f"✅ *{today.strftime('%A %d %b')}* — tasks saved:\n\n{bullets}\n\n"
        "I'll check in tonight at *9 PM* 🌙",
        parse_mode="Markdown",
    )
    return ConversationHandler.END


# A plain message handler that catches morning-push replies
# (when the user just types tasks without /tasks command)
async def freetext_tasks(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    awaiting = application.bot_data.get("awaiting_tasks", set())
    if user_id not in awaiting:
        return  # not expecting tasks — ignore

    raw = update.message.text.strip()
    if not raw:
        await update.message.reply_text("❌ Message is empty. Send at least one task.")
        return

    lines = [l.strip() for l in raw.splitlines() if l.strip()]
    if not lines:
        return

    # Validate word count per task (max 50 words)
    too_long = [l for l in lines if len(l.split()) > 50]
    if too_long:
        culprit = too_long[0][:60] + ("…" if len(too_long[0]) > 60 else "")
        await update.message.reply_text(
            f"❌ Each task must be *50 words or fewer*.\n\n"
            f"This one is too long:\n_{culprit}_\n\n"
            "Please shorten it and try again.",
            parse_mode="Markdown",
        )
        return

    lines = lines[:7]
    today = date.today()

    async with db_pool.acquire() as c:
        await c.execute(
            "DELETE FROM daily_tasks WHERE user_id=$1 AND task_date=$2",
            user_id, today,
        )
        for pos, title in enumerate(lines, 1):
            await c.execute(
                "INSERT INTO daily_tasks(user_id, task_date, title, position) "
                "VALUES($1,$2,$3,$4)",
                user_id, today, title, pos,
            )

    awaiting.discard(user_id)
    bullets = "\n".join(f"  {i+1}. {t}" for i, t in enumerate(lines))
    await update.message.reply_text(
        f"✅ *{today.strftime('%A %d %b')}* — tasks saved:\n\n{bullets}\n\n"
        "I'll check in tonight at *9 PM* 🌙",
        parse_mode="Markdown",
    )


# ─────────────────────────────────────────────────────────────
#  Evening check-in  (21:00 UTC)
# ─────────────────────────────────────────────────────────────
async def evening_checkin(user_id: int):
    today = date.today()
    async with db_pool.acquire() as c:
        tasks = await get_today_tasks(c, user_id, today)

    if not tasks:
        # User never set tasks today — remind them and skip check-in
        try:
            await application.bot.send_message(
                chat_id=user_id,
                text=(
                    "🌙 Evening! You didn't set any tasks this morning.\n"
                    "No worries — fresh start tomorrow 💪\n\n"
                    "_Use /tasks any morning to get started._"
                ),
                parse_mode="Markdown",
            )
        except Exception as e:
            logger.warning(f"evening (no tasks) failed for {user_id}: {e}")
        return

    kb = task_checkin_keyboard(tasks, today)
    try:
        await application.bot.send_message(
            chat_id=user_id,
            text=(
                f"🌙 *Evening check-in — {today.strftime('%A, %d %b')}*\n\n"
                "How did your day go? Tap each task you completed ✅\n"
                "then press *Save & Write Journal*."
            ),
            parse_mode="Markdown",
            reply_markup=kb,
        )
    except Exception as e:
        logger.warning(f"evening_checkin failed for {user_id}: {e}")


# ─────────────────────────────────────────────────────────────
#  Callback: toggle task tick
# ─────────────────────────────────────────────────────────────
async def cb_tick(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    _, task_id, day_iso = query.data.split("|")
    task_id = int(task_id)
    day     = date.fromisoformat(day_iso)
    user_id = update.effective_user.id

    async with db_pool.acquire() as c:
        await c.execute(
            "UPDATE daily_tasks SET done = NOT done WHERE id=$1 AND user_id=$2",
            task_id, user_id,
        )
        tasks = await get_today_tasks(c, user_id, day)

    await query.edit_message_reply_markup(
        reply_markup=task_checkin_keyboard(tasks, day)
    )


# ─────────────────────────────────────────────────────────────
#  Callback: Save & open journal
# ─────────────────────────────────────────────────────────────
async def cb_save_and_journal(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query   = update.callback_query
    await query.answer()
    _, day_iso = query.data.split("|")
    day     = date.fromisoformat(day_iso)
    user_id = update.effective_user.id

    async with db_pool.acquire() as c:
        tasks = await get_today_tasks(c, user_id, day)

    done_count = sum(1 for t in tasks if t["done"])
    total      = len(tasks)
    pct        = round((done_count / total) * 100) if total else 0

    # Build summary lines
    lines = [("✅" if t["done"] else "❌") + f"  {t['title']}" for t in tasks]
    summary = "\n".join(lines)

    # Pick a closing line based on score
    if pct == 100:
        verdict = "🏆 Perfect day! You crushed every single task."
    elif pct >= 70:
        verdict = "💪 Solid effort — most things got done."
    elif pct >= 40:
        verdict = "📈 Decent progress. Tomorrow you'll do even better."
    else:
        verdict = "🌱 Tough day — but showing up counts. Keep going."

    context.user_data["pending_journal_date"] = day_iso

    await query.edit_message_text(
        f"📋 *{day.strftime('%A, %d %b')} — Day Summary*\n\n"
        f"{summary}\n\n"
        f"{progress_bar(done_count, total)}  ({done_count}/{total} tasks)\n\n"
        f"{verdict}\n\n"
        "─────────────────────\n"
        "✍️ *Write your journal for today*\n"
        "How did it go? What felt good? What was hard?\n\n"
        "_Type anything, or /skip to skip._",
        parse_mode="Markdown",
    )
    return AWAITING_JOURNAL


# ─────────────────────────────────────────────────────────────
#  Journal text received
# ─────────────────────────────────────────────────────────────
async def journal_received(update: Update, context: ContextTypes.DEFAULT_TYPE):
    day_iso = context.user_data.pop("pending_journal_date", None)
    if not day_iso:
        return ConversationHandler.END

    entry = update.message.text.strip()
    if not entry:
        await update.message.reply_text("❌ Journal entry can't be empty. Write something, or /skip.")
        context.user_data["pending_journal_date"] = day_iso   # restore so they can retry
        return AWAITING_JOURNAL

    word_count = len(entry.split())
    if word_count > 500:
        await update.message.reply_text(
            f"❌ Your journal is *{word_count} words* — the limit is *500 words*.\n\n"
            "Please trim it a bit and send again, or /skip.",
            parse_mode="Markdown",
        )
        context.user_data["pending_journal_date"] = day_iso   # restore so they can retry
        return AWAITING_JOURNAL

    day     = date.fromisoformat(day_iso)
    ws      = week_monday(day)
    user_id = update.effective_user.id

    async with db_pool.acquire() as c:
        await c.execute(
            """
            INSERT INTO journals(user_id, journal_date, week_start, entry)
            VALUES($1,$2,$3,$4)
            ON CONFLICT(user_id, journal_date) DO UPDATE SET entry=$4
            """,
            user_id, day, ws, entry,
        )

    await update.message.reply_text(
        "📔 Journal saved!\n\n"
        "Great work reflecting on your day. Rest well — I'll be back tomorrow morning 🌅",
    )
    return ConversationHandler.END


async def cmd_skip(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.pop("pending_journal_date", None)
    await update.message.reply_text(
        "⏭️ Skipped. Rest well — fresh start tomorrow! 🌅"
    )
    return ConversationHandler.END


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("↩️ Cancelled.")
    return ConversationHandler.END


# ─────────────────────────────────────────────────────────────
#  /wake  — ping the server to pull it out of idle sleep
# ─────────────────────────────────────────────────────────────
async def cmd_wake(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Send a "loading" message first so the user sees immediate feedback
    loading_msg = await update.message.reply_text("⏳ Waking up the server...")

    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(f"{SELF_URL}/")
        if resp.status_code == 200:
            await loading_msg.edit_text(
                "✅ *Server is awake and ready!*\n\n"
                "You can now use all commands normally.",
                parse_mode="Markdown",
            )
        else:
            await loading_msg.edit_text(
                f"⚠️ Server responded with status *{resp.status_code}*.\n"
                "It may still be starting — wait a few seconds and try again.",
                parse_mode="Markdown",
            )
    except httpx.TimeoutException:
        await loading_msg.edit_text(
            "⏱ The server is taking too long to respond — it might still be "
            "spinning up. Wait 10–15 seconds and try /wake again.",
        )
    except Exception as e:
        logger.warning(f"wake ping failed: {e}")
        await loading_msg.edit_text(
            "❌ Could not reach the server. Try again in a moment.",
        )


# ─────────────────────────────────────────────────────────────
#  /clearhistory  — wipe all data for this user
# ─────────────────────────────────────────────────────────────

async def cmd_clearhistory(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "⚠️ *This will permanently delete all your data:*\n\n"
        "• Every task from every day\n"
        "• Every journal entry\n"
        "• Your entire history\n\n"
        "This *cannot be undone*.\n\n"
        "Type *DELETE* to confirm, or /cancel to go back.",
        parse_mode="Markdown",
    )
    return CONFIRM_CLEAR


async def confirm_clear(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message.text.strip() != "DELETE":
        await update.message.reply_text(
            "❌ That doesn't match. Type exactly *DELETE* to confirm, or /cancel.",
            parse_mode="Markdown",
        )
        return CONFIRM_CLEAR

    user_id = update.effective_user.id
    async with db_pool.acquire() as c:
        await c.execute("DELETE FROM journals    WHERE user_id=$1", user_id)
        await c.execute("DELETE FROM daily_tasks WHERE user_id=$1", user_id)

    await update.message.reply_text(
        "🗑 Done. All your tasks and journals have been deleted.\n\n"
        "You're starting fresh — I'll see you tomorrow morning at *8 AM* 🌅",
        parse_mode="Markdown",
    )
    return ConversationHandler.END


# ─────────────────────────────────────────────────────────────
#  Sunday weekly report  (21:30 UTC every Sunday)
# ─────────────────────────────────────────────────────────────
async def weekly_report(user_id: int):
    today = date.today()
    ws    = week_monday(today)   # Monday of this week
    we    = ws + timedelta(6)    # Sunday

    async with db_pool.acquire() as c:
        tasks = await c.fetch(
            "SELECT task_date, title, done FROM daily_tasks "
            "WHERE user_id=$1 AND task_date >= $2 AND task_date <= $3 "
            "ORDER BY task_date, position",
            user_id, ws, we,
        )
        journals = await c.fetch(
            "SELECT journal_date FROM journals "
            "WHERE user_id=$1 AND week_start=$2 ORDER BY journal_date",
            user_id, ws,
        )

    if not tasks:
        # No tasks at all this week — skip silently, no message
        return

    # Only generate the report if all 7 days have at least one task recorded
    days_with_tasks = {t["task_date"] for t in tasks}
    full_week = {ws + timedelta(i) for i in range(7)}
    missing_days = full_week - days_with_tasks
    if missing_days:
        try:
            missing_names = ", ".join(
                (ws + timedelta(i)).strftime("%A")
                for i in range(7)
                if (ws + timedelta(i)) in missing_days
            )
            await application.bot.send_message(
                chat_id=user_id,
                text=(
                    "🗓 *Weekly Report*\n\n"
                    f"You didn't log tasks on: *{missing_names}*.\n\n"
                    "A full report needs all 7 days of data. "
                    "Keep at it next week — consistency is everything! 💪"
                ),
                parse_mode="Markdown",
            )
        except Exception as e:
            logger.warning(f"weekly_report (incomplete week) for {user_id}: {e}")
        return

    # Aggregate by day
    day_data: dict[date, dict] = defaultdict(lambda: {"done": 0, "total": 0})
    for t in tasks:
        d = t["task_date"]
        day_data[d]["total"] += 1
        if t["done"]:
            day_data[d]["done"] += 1

    total_done  = sum(v["done"]  for v in day_data.values())
    total_tasks = sum(v["total"] for v in day_data.values())
    overall_pct = round((total_done / total_tasks) * 100) if total_tasks else 0

    # Trophy based on score
    if overall_pct == 100:
        trophy = "🏆 *Flawless week!* You did everything you set out to do."
    elif overall_pct >= 80:
        trophy = "🥇 *Excellent week!* Nearly perfect — keep that momentum."
    elif overall_pct >= 60:
        trophy = "🥈 *Good week!* More than half done — solid consistency."
    elif overall_pct >= 40:
        trophy = "🥉 *Decent effort.* Room to grow — next week will be better."
    else:
        trophy = "💡 *Tough week.* Every week is a chance to reset and improve."

    day_names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

    lines = [
        f"📊 *Weekly Report*",
        f"_{ws.strftime('%d %b')} – {we.strftime('%d %b %Y')}_\n",
        f"{'─' * 24}",
    ]

    for i in range(7):
        d = ws + timedelta(i)
        label = day_names[i]
        if d in day_data:
            done  = day_data[d]["done"]
            total = day_data[d]["total"]
            bar   = progress_bar(done, total, length=8)
            lines.append(f"*{label}*  {bar}   {done}/{total}")
        else:
            lines.append(f"*{label}*  {'▱' * 8}   no tasks")

    lines += [
        f"\n{'─' * 24}",
        f"🎯 *Overall:*  {progress_bar(total_done, total_tasks)}",
        f"       {total_done} / {total_tasks} tasks completed\n",
        trophy,
    ]

    text = "\n".join(lines)

    # Attach journal buttons if any
    if journals:
        text += "\n\n📔 *This week's journals* (tap to read):"
        kb_rows = [[InlineKeyboardButton(
            j["journal_date"].strftime("%A %d %b"),
            callback_data=f"readj|{j['journal_date'].isoformat()}",
        )] for j in journals]
        kb = InlineKeyboardMarkup(kb_rows)
    else:
        kb = None

    try:
        await application.bot.send_message(
            chat_id=user_id,
            text=text,
            parse_mode="Markdown",
            reply_markup=kb,
        )
        # Follow up with new-week message
        await application.bot.send_message(
            chat_id=user_id,
            text=(
                "🌱 *A new week starts tomorrow!*\n\n"
                "I'll be in your inbox at *8 AM Monday* to kick things off.\n"
                "Rest well tonight 🌙"
            ),
            parse_mode="Markdown",
        )
    except Exception as e:
        logger.warning(f"weekly_report failed for {user_id}: {e}")


# ─────────────────────────────────────────────────────────────
#  /mystats
# ─────────────────────────────────────────────────────────────
async def cmd_mystats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    today   = date.today()
    ws      = week_monday(today)
    we      = ws + timedelta(6)

    async with db_pool.acquire() as c:
        tasks = await c.fetch(
            "SELECT task_date, title, position, done FROM daily_tasks "
            "WHERE user_id=$1 AND task_date >= $2 AND task_date <= $3 "
            "ORDER BY task_date, position",
            user_id, ws, we,
        )
        journals = await c.fetch(
            "SELECT journal_date FROM journals "
            "WHERE user_id=$1 AND week_start=$2 ORDER BY journal_date",
            user_id, ws,
        )

    if not tasks:
        await update.message.reply_text(
            "📭 No tasks set yet this week.\n"
            "I'll ask you tomorrow morning, or use /tasks to set them now!"
        )
        return

    day_data: dict[date, dict] = defaultdict(lambda: {"done": 0, "total": 0})
    for t in tasks:
        d = t["task_date"]
        day_data[d]["total"] += 1
        if t["done"]:
            day_data[d]["done"] += 1

    total_done  = sum(v["done"]  for v in day_data.values())
    total_tasks = sum(v["total"] for v in day_data.values())
    days_elapsed = (today - ws).days + 1
    day_names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

    lines = [
        f"📊 *This Week — {ws.strftime('%d %b')} to {we.strftime('%d %b')}*",
        f"_Day {days_elapsed} of 7_\n",
        "─────────────────────",
    ]
    for i in range(min(days_elapsed, 7)):
        d     = ws + timedelta(i)
        label = day_names[i]
        if d in day_data:
            done  = day_data[d]["done"]
            total = day_data[d]["total"]
            bar   = progress_bar(done, total, length=8)
            lines.append(f"*{label}*  {bar}   {done}/{total}")
        else:
            lines.append(f"*{label}*  {'▱' * 8}   no tasks")

    lines += [
        "\n─────────────────────",
        f"🎯 *Overall:*  {progress_bar(total_done, total_tasks)}",
        f"       {total_done} / {total_tasks} tasks",
    ]

    text = "\n".join(lines)

    if journals:
        text += "\n\n📔 *Journals this week* (tap to read):"
        kb_rows = [[InlineKeyboardButton(
            j["journal_date"].strftime("%A %d %b"),
            callback_data=f"readj|{j['journal_date'].isoformat()}",
        )] for j in journals]
        await update.message.reply_text(
            text, parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(kb_rows),
        )
    else:
        await update.message.reply_text(text, parse_mode="Markdown")


# ─────────────────────────────────────────────────────────────
#  /history
# ─────────────────────────────────────────────────────────────
async def cmd_history(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    async with db_pool.acquire() as c:
        rows = await c.fetch(
            """
            SELECT DISTINCT week_start FROM journals WHERE user_id=$1
            UNION
            SELECT DISTINCT date_trunc('week', task_date)::date
              FROM daily_tasks WHERE user_id=$1
            ORDER BY week_start DESC
            LIMIT 20
            """,
            user_id,
        )
    if not rows:
        await update.message.reply_text("📭 No history yet. Complete at least a few days first!")
        return

    kb_rows = [[InlineKeyboardButton(
        f"Week of {r['week_start'].strftime('%d %b %Y')}",
        callback_data=f"hist|{r['week_start'].isoformat()}",
    )] for r in rows]

    await update.message.reply_text(
        "🗓 *Your past weeks* — tap one to see its report:",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(kb_rows),
    )


async def cb_history_week(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query   = update.callback_query
    await query.answer()
    _, ws_iso = query.data.split("|")
    ws      = date.fromisoformat(ws_iso)
    we      = ws + timedelta(6)
    user_id = update.effective_user.id

    async with db_pool.acquire() as c:
        tasks = await c.fetch(
            "SELECT task_date, done FROM daily_tasks "
            "WHERE user_id=$1 AND task_date >= $2 AND task_date <= $3",
            user_id, ws, we,
        )
        journals = await c.fetch(
            "SELECT journal_date FROM journals "
            "WHERE user_id=$1 AND week_start=$2 ORDER BY journal_date",
            user_id, ws,
        )

    day_data: dict[date, dict] = defaultdict(lambda: {"done": 0, "total": 0})
    for t in tasks:
        d = t["task_date"]
        day_data[d]["total"] += 1
        if t["done"]:
            day_data[d]["done"] += 1

    total_done  = sum(v["done"]  for v in day_data.values())
    total_tasks = sum(v["total"] for v in day_data.values())
    day_names   = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

    lines = [
        f"📊 *Week of {ws.strftime('%d %b')} – {we.strftime('%d %b %Y')}*\n",
        "─────────────────────",
    ]
    for i in range(7):
        d     = ws + timedelta(i)
        label = day_names[i]
        if d in day_data:
            done  = day_data[d]["done"]
            total = day_data[d]["total"]
            bar   = progress_bar(done, total, length=8)
            lines.append(f"*{label}*  {bar}   {done}/{total}")
        else:
            lines.append(f"*{label}*  {'▱' * 8}   no tasks")

    lines += [
        "\n─────────────────────",
        f"🎯 *Overall:*  {progress_bar(total_done, total_tasks)}",
        f"       {total_done} / {total_tasks} tasks",
    ]

    text  = "\n".join(lines)
    kb_rows = []
    if journals:
        text += "\n\n📔 *Journals* (tap to read):"
        kb_rows = [[InlineKeyboardButton(
            j["journal_date"].strftime("%A %d %b"),
            callback_data=f"readj|{j['journal_date'].isoformat()}",
        )] for j in journals]

    kb_rows.append([InlineKeyboardButton("« Back", callback_data="hist_back")])
    await query.edit_message_text(
        text, parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(kb_rows),
    )


async def cb_history_back(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query   = update.callback_query
    await query.answer()
    user_id = update.effective_user.id

    async with db_pool.acquire() as c:
        rows = await c.fetch(
            """
            SELECT DISTINCT week_start FROM journals WHERE user_id=$1
            UNION
            SELECT DISTINCT date_trunc('week', task_date)::date
              FROM daily_tasks WHERE user_id=$1
            ORDER BY week_start DESC LIMIT 20
            """,
            user_id,
        )
    kb_rows = [[InlineKeyboardButton(
        f"Week of {r['week_start'].strftime('%d %b %Y')}",
        callback_data=f"hist|{r['week_start'].isoformat()}",
    )] for r in rows]

    await query.edit_message_text(
        "🗓 *Your past weeks* — tap one to see its report:",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(kb_rows),
    )


# ─────────────────────────────────────────────────────────────
#  /journals
# ─────────────────────────────────────────────────────────────
async def cmd_journals(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    async with db_pool.acquire() as c:
        rows = await c.fetch(
            "SELECT journal_date FROM journals WHERE user_id=$1 "
            "ORDER BY journal_date DESC LIMIT 30",
            user_id,
        )
    if not rows:
        await update.message.reply_text(
            "📭 No journal entries yet — they appear after evening check-ins."
        )
        return

    kb_rows = [[InlineKeyboardButton(
        r["journal_date"].strftime("%A, %d %b %Y"),
        callback_data=f"readj|{r['journal_date'].isoformat()}",
    )] for r in rows]

    await update.message.reply_text(
        "📔 *Your Journals* — tap a date to read:",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(kb_rows),
    )


async def cb_read_journal(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query   = update.callback_query
    await query.answer()
    _, day_iso = query.data.split("|")
    day     = date.fromisoformat(day_iso)
    user_id = update.effective_user.id

    async with db_pool.acquire() as c:
        row = await c.fetchrow(
            "SELECT entry FROM journals WHERE user_id=$1 AND journal_date=$2",
            user_id, day,
        )
    if not row:
        await query.answer("No entry found.", show_alert=True)
        return

    await query.message.reply_text(
        f"📔 *{day.strftime('%A, %d %b %Y')}*\n\n{row['entry']}",
        parse_mode="Markdown",
    )


# ─────────────────────────────────────────────────────────────
#  /download
# ─────────────────────────────────────────────────────────────
async def cmd_download(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    async with db_pool.acquire() as c:
        tasks = await c.fetch(
            "SELECT task_date, title, position, done FROM daily_tasks "
            "WHERE user_id=$1 ORDER BY task_date, position",
            user_id,
        )
        all_journals = await c.fetch(
            "SELECT journal_date, entry FROM journals "
            "WHERE user_id=$1 ORDER BY journal_date",
            user_id,
        )

    if not tasks and not all_journals:
        await update.message.reply_text(
            "📭 Nothing to export yet. Use the bot for a few days first!"
        )
        return

    # Group tasks by day
    day_tasks: dict[date, list] = defaultdict(list)
    for t in tasks:
        day_tasks[t["task_date"]].append(t)

    journal_map = {j["journal_date"]: j["entry"] for j in all_journals}

    buf  = io.StringIO()
    buf.write(f"Habit Tracker Export\n")
    buf.write(f"User ID : {user_id}\n")
    buf.write(f"Generated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}\n")
    buf.write("=" * 50 + "\n\n")

    # Group days into weeks
    all_days = sorted(set(list(day_tasks.keys()) + list(journal_map.keys())))
    if not all_days:
        await update.message.reply_text("📭 Nothing to export yet.")
        return

    current_ws = None
    for d in all_days:
        ws = week_monday(d)
        if ws != current_ws:
            current_ws = ws
            we = ws + timedelta(6)
            buf.write(f"\n{'─'*50}\n")
            buf.write(f"WEEK: {ws.strftime('%d %b')} – {we.strftime('%d %b %Y')}\n")
            buf.write(f"{'─'*50}\n")

        buf.write(f"\n  {d.strftime('%A %d %b')}\n")

        if d in day_tasks:
            for t in day_tasks[d]:
                mark = "✅" if t["done"] else "❌"
                buf.write(f"    {mark} {t['title']}\n")
        else:
            buf.write("    (no tasks set)\n")

        if d in journal_map:
            buf.write(f"\n  Journal:\n")
            for line in journal_map[d].splitlines():
                buf.write(f"    {line}\n")

    buf.seek(0)
    fname = f"habits_{user_id}_{date.today().isoformat()}.txt"
    await update.message.reply_document(
        document=io.BytesIO(buf.getvalue().encode()),
        filename=fname,
        caption="📦 Your full habit tracker history — every day, every task, every journal.",
    )


# ─────────────────────────────────────────────────────────────
#  Scheduler
# ─────────────────────────────────────────────────────────────
def _add_user_jobs(user_id: int):
    morning_id = f"morning_{user_id}"
    evening_id = f"evening_{user_id}"
    weekly_id  = f"weekly_{user_id}"

    if not scheduler.get_job(morning_id):
        scheduler.add_job(
            morning_push, "cron",
            hour=8, minute=0,
            args=[user_id],
            id=morning_id,
            replace_existing=True,
        )
    if not scheduler.get_job(evening_id):
        scheduler.add_job(
            evening_checkin, "cron",
            hour=21, minute=0,
            args=[user_id],
            id=evening_id,
            replace_existing=True,
        )
    if not scheduler.get_job(weekly_id):
        # Sunday = day_of_week 6
        scheduler.add_job(
            weekly_report, "cron",
            day_of_week="sun", hour=21, minute=30,
            args=[user_id],
            id=weekly_id,
            replace_existing=True,
        )


async def schedule_all_users():
    if not db_pool:
        return
    async with db_pool.acquire() as c:
        users = await c.fetch("SELECT user_id FROM users")
    for row in users:
        _add_user_jobs(row["user_id"])


# ─────────────────────────────────────────────────────────────
#  Wire up handlers
# ─────────────────────────────────────────────────────────────

# Tasks conversation (triggered by /tasks command)
tasks_conv = ConversationHandler(
    entry_points=[CommandHandler("tasks", cmd_tasks)],
    states={
        AWAITING_TASKS: [
            MessageHandler(filters.TEXT & ~filters.COMMAND, tasks_received)
        ]
    },
    fallbacks=[CommandHandler("cancel", cmd_cancel)],
    per_user=True,
    per_chat=True,
)

# Journal conversation (triggered by inline "Save & Write Journal" button)
journal_conv = ConversationHandler(
    entry_points=[CallbackQueryHandler(cb_save_and_journal, pattern=r"^save\|")],
    states={
        AWAITING_JOURNAL: [
            MessageHandler(filters.TEXT & ~filters.COMMAND, journal_received),
            CommandHandler("skip", cmd_skip),
        ]
    },
    fallbacks=[CommandHandler("cancel", cmd_cancel)],
    per_user=True,
    per_chat=True,
)

# Clear history conversation — requires typing DELETE to confirm
clear_conv = ConversationHandler(
    entry_points=[CommandHandler("clearhistory", cmd_clearhistory)],
    states={
        CONFIRM_CLEAR: [
            MessageHandler(filters.TEXT & ~filters.COMMAND, confirm_clear)
        ]
    },
    fallbacks=[CommandHandler("cancel", cmd_cancel)],
    per_user=True,
    per_chat=True,
)

application.add_handler(CommandHandler("start", cmd_start))
application.add_handler(CommandHandler("wake", cmd_wake))
application.add_handler(CommandHandler("mystats", cmd_mystats))
application.add_handler(CommandHandler("history", cmd_history))
application.add_handler(CommandHandler("journals", cmd_journals))
application.add_handler(CommandHandler("download", cmd_download))
application.add_handler(tasks_conv)
application.add_handler(journal_conv)
application.add_handler(clear_conv)
application.add_handler(CallbackQueryHandler(cb_tick,          pattern=r"^tick\|"))
application.add_handler(CallbackQueryHandler(cb_history_week,  pattern=r"^hist\|"))
application.add_handler(CallbackQueryHandler(cb_history_back,  pattern=r"^hist_back$"))
application.add_handler(CallbackQueryHandler(cb_read_journal,  pattern=r"^readj\|"))
# Catch freetext morning-push replies (lowest priority)
application.add_handler(MessageHandler(
    filters.TEXT & ~filters.COMMAND, freetext_tasks
))


# ─────────────────────────────────────────────────────────────
#  Lifespan
# ─────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app):
    global db_pool

    db_pool = await asyncpg.create_pool(DATABASE_URL)
    await db_setup()
    logger.info("Postgres connected and schema ready.")

    await schedule_all_users()
    scheduler.start()
    logger.info("Scheduler started.")

    await application.initialize()
    await application.start()
    await application.bot.set_webhook(
        url=WEBHOOK_URL,
        secret_token=WEBHOOK_SECRET,
        allowed_updates=Update.ALL_TYPES,
    )
    logger.info(f"Webhook set → {WEBHOOK_URL}")

    await application.bot.set_my_commands([
        ("start",        "Register and see how the bot works"),
        ("wake",         "Wake the server if it went idle"),
        ("tasks",        "Set or replace today's tasks"),
        ("mystats",      "This week's progress"),
        ("history",      "Browse past weeks"),
        ("journals",     "Read your journal entries"),
        ("download",     "Export all your data as a text file"),
        ("skip",         "Skip writing today's journal"),
        ("clearhistory", "Permanently delete all your data"),
    ])
    logger.info("Bot commands registered.")

    yield

    scheduler.shutdown(wait=False)
    await application.stop()
    await application.shutdown()
    await db_pool.close()


# ─────────────────────────────────────────────────────────────
#  HTTP routes
# ─────────────────────────────────────────────────────────────
async def telegram_webhook(request: Request) -> Response:
    if request.headers.get("X-Telegram-Bot-Api-Secret-Token") != WEBHOOK_SECRET:
        return Response(status_code=403)
    data   = await request.json()
    update = Update.de_json(data, application.bot)
    await application.update_queue.put(update)
    return Response()


async def health(request: Request) -> PlainTextResponse:
    return PlainTextResponse("ok")


starlette_app = Starlette(
    routes=[
        Route("/",          health,            methods=["GET"]),
        Route(WEBHOOK_PATH, telegram_webhook,  methods=["POST"]),
    ],
    lifespan=lifespan,
)
