"""
Habit Tracker Telegram Bot
==========================
Features
--------
* /start          – register and onboard
* /setgoals       – set up to 5 weekly habits (new week resets them)
* /mystats        – weekly progress with emoji bars + inline journal viewer
* /history        – browse past weeks (inline dropdown)
* /journals       – read journal entries for any past week
* /download       – get all your data as a text file

Scheduled jobs (per user, stored in Postgres)
----------------------------------------------
* 08:00 local (UTC stored) – morning push: list today's tasks
* 21:00 local (UTC stored) – evening check-in: tick completed tasks → journal prompt

Architecture
------------
Starlette ASGI + python-telegram-bot webhooks + asyncpg + APScheduler
"""

import io
import json
import logging
import os
import re
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

import asyncpg
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.routing import Route
from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    ConversationHandler,
    MessageHandler,
    filters,
)

# ─────────────────────────────────────────────
#  Logging
# ─────────────────────────────────────────────
logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────
#  Config
# ─────────────────────────────────────────────
BOT_TOKEN = os.environ["BOT_TOKEN"]
WEBHOOK_URL = os.environ["WEBHOOK_URL"]
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "change-me-in-prod")
WEBHOOK_PATH = "/telegram"
DATABASE_URL = os.environ.get("DATABASE_URL", "")

# Conversation states
GOALS_INPUT = 1
JOURNAL_INPUT = 2

# ─────────────────────────────────────────────
#  Globals
# ─────────────────────────────────────────────
db_pool: asyncpg.Pool | None = None
scheduler = AsyncIOScheduler(timezone="UTC")
application = Application.builder().token(BOT_TOKEN).build()

# ─────────────────────────────────────────────
#  DB helpers
# ─────────────────────────────────────────────
async def db_setup():
    async with db_pool.acquire() as c:
        await c.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id     BIGINT PRIMARY KEY,
            username    TEXT,
            first_name  TEXT,
            tz_offset   INT  DEFAULT 0,   -- hours offset from UTC  (+3 = EAT etc.)
            created_at  TIMESTAMPTZ DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS weeks (
            id          SERIAL PRIMARY KEY,
            user_id     BIGINT REFERENCES users(user_id),
            week_start  DATE NOT NULL,          -- Monday of that week
            created_at  TIMESTAMPTZ DEFAULT NOW(),
            UNIQUE(user_id, week_start)
        );

        CREATE TABLE IF NOT EXISTS tasks (
            id          SERIAL PRIMARY KEY,
            week_id     INT REFERENCES weeks(id),
            user_id     BIGINT REFERENCES users(user_id),
            title       TEXT NOT NULL,
            position    INT  NOT NULL           -- 1-5
        );

        CREATE TABLE IF NOT EXISTS checkins (
            id          SERIAL PRIMARY KEY,
            user_id     BIGINT REFERENCES users(user_id),
            task_id     INT REFERENCES tasks(id),
            checkin_date DATE NOT NULL,
            done        BOOLEAN DEFAULT FALSE,
            UNIQUE(task_id, checkin_date)
        );

        CREATE TABLE IF NOT EXISTS journals (
            id          SERIAL PRIMARY KEY,
            user_id     BIGINT REFERENCES users(user_id),
            journal_date DATE NOT NULL,
            week_start  DATE NOT NULL,
            entry       TEXT NOT NULL,
            created_at  TIMESTAMPTZ DEFAULT NOW(),
            UNIQUE(user_id, journal_date)
        );
        """)


def week_monday(d: date) -> date:
    """Return the Monday of the week containing *d*."""
    return d - timedelta(days=d.weekday())


async def get_or_create_week(conn, user_id: int, week_start: date) -> int:
    row = await conn.fetchrow(
        "SELECT id FROM weeks WHERE user_id=$1 AND week_start=$2",
        user_id, week_start,
    )
    if row:
        return row["id"]
    return await conn.fetchval(
        "INSERT INTO weeks(user_id, week_start) VALUES($1,$2) RETURNING id",
        user_id, week_start,
    )


async def get_active_tasks(conn, user_id: int, week_start: date):
    return await conn.fetch(
        """
        SELECT t.id, t.title, t.position
        FROM tasks t
        JOIN weeks w ON w.id = t.week_id
        WHERE t.user_id=$1 AND w.week_start=$2
        ORDER BY t.position
        """,
        user_id, week_start,
    )


async def get_checkins_for_day(conn, user_id: int, day: date):
    return await conn.fetch(
        """
        SELECT c.id, c.task_id, c.done, t.title
        FROM checkins c
        JOIN tasks t ON t.id = c.task_id
        WHERE c.user_id=$1 AND c.checkin_date=$2
        ORDER BY t.position
        """,
        user_id, day,
    )


# ─────────────────────────────────────────────
#  Utility: build check-in keyboard
# ─────────────────────────────────────────────
def checkin_keyboard(checkins, day: date) -> InlineKeyboardMarkup:
    """
    One button per task showing ✅/⬜ state.
    Callback data: ci|<checkin_id>|<day_iso>
    Bottom row: "Save & Write Journal" button.
    """
    rows = []
    for ci in checkins:
        mark = "✅" if ci["done"] else "⬜"
        rows.append([InlineKeyboardButton(
            f"{mark} {ci['title']}",
            callback_data=f"ci|{ci['id']}|{day.isoformat()}",
        )])
    rows.append([InlineKeyboardButton(
        "📝 Save & Write Journal",
        callback_data=f"journal_start|{day.isoformat()}",
    )])
    return InlineKeyboardMarkup(rows)


def stats_progress_bar(done: int, total: int, length: int = 10) -> str:
    if total == 0:
        return "▱" * length + "  –"
    filled = round((done / total) * length)
    pct = round((done / total) * 100)
    return "▰" * filled + "▱" * (length - filled) + f"  {pct}%"


# ─────────────────────────────────────────────
#  /start
# ─────────────────────────────────────────────
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    async with db_pool.acquire() as c:
        await c.execute(
            """
            INSERT INTO users(user_id, username, first_name)
            VALUES($1,$2,$3)
            ON CONFLICT(user_id) DO UPDATE
              SET username=$2, first_name=$3
            """,
            user.id, user.username, user.first_name,
        )
    await update.message.reply_text(
        f"👋 Hey *{user.first_name}*! Welcome to your personal *Habit Tracker*.\n\n"
        "Here's what I can do:\n"
        "• /setgoals – set your habits for this week\n"
        "• /mystats – see this week's progress\n"
        "• /history – browse past weeks\n"
        "• /journals – read your journal entries\n"
        "• /download – export all your data\n\n"
        "Every morning at *8 AM* I'll remind you of today's tasks.\n"
        "Every evening at *9 PM* I'll check in so you can tick off what you did.\n\n"
        "Start with /setgoals 🚀",
        parse_mode="Markdown",
    )


# ─────────────────────────────────────────────
#  /setgoals  (ConversationHandler)
# ─────────────────────────────────────────────
async def cmd_setgoals(update: Update, context: ContextTypes.DEFAULT_TYPE):
    today = date.today()
    ws = week_monday(today)
    async with db_pool.acquire() as c:
        existing = await get_active_tasks(c, update.effective_user.id, ws)
    if existing:
        titles = "\n".join(f"  {i+1}. {t['title']}" for i, t in enumerate(existing))
        await update.message.reply_text(
            f"📋 You already have *{len(existing)} habit(s)* set for this week "
            f"(*{ws.strftime('%d %b')} – {(ws+timedelta(6)).strftime('%d %b')}*):\n\n"
            f"{titles}\n\n"
            "Send me a new list to *replace* them, or /cancel to keep these.\n\n"
            "_Send up to 5 habits, one per line._",
            parse_mode="Markdown",
        )
    else:
        await update.message.reply_text(
            f"📝 Let's set your habits for this week "
            f"(*{ws.strftime('%d %b')} – {(ws+timedelta(6)).strftime('%d %b')}*).\n\n"
            "Send me up to *5 habits*, one per line.\n\n"
            "_Example:_\n`Read 20 pages\nMeditate 10 min\nNo sugar\nExercise\nSleep by 11 PM`",
            parse_mode="Markdown",
        )
    return GOALS_INPUT


async def goals_received(update: Update, context: ContextTypes.DEFAULT_TYPE):
    lines = [l.strip() for l in update.message.text.strip().splitlines() if l.strip()]
    if not lines:
        await update.message.reply_text("❌ I didn't catch any habits. Try again or /cancel.")
        return GOALS_INPUT
    lines = lines[:5]
    user_id = update.effective_user.id
    today = date.today()
    ws = week_monday(today)

    async with db_pool.acquire() as c:
        week_id = await get_or_create_week(c, user_id, ws)
        # wipe old tasks (and their check-ins) for this week
        old_tasks = await c.fetch(
            "SELECT id FROM tasks WHERE week_id=$1", week_id
        )
        for ot in old_tasks:
            await c.execute("DELETE FROM checkins WHERE task_id=$1", ot["id"])
        await c.execute("DELETE FROM tasks WHERE week_id=$1", week_id)
        for pos, title in enumerate(lines, 1):
            await c.execute(
                "INSERT INTO tasks(week_id, user_id, title, position) VALUES($1,$2,$3,$4)",
                week_id, user_id, title, pos,
            )

    bullets = "\n".join(f"  {i+1}. {t}" for i, t in enumerate(lines))
    await update.message.reply_text(
        f"✅ Your habits for this week are set:\n\n{bullets}\n\n"
        "I'll ping you at *8 AM* tomorrow morning! 🌅",
        parse_mode="Markdown",
    )
    return ConversationHandler.END


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("↩️ Cancelled. Your current goals are unchanged.")
    return ConversationHandler.END


# ─────────────────────────────────────────────
#  Morning push  (called by scheduler)
# ─────────────────────────────────────────────
async def morning_push(user_id: int):
    today = date.today()
    ws = week_monday(today)
    async with db_pool.acquire() as c:
        tasks = await get_active_tasks(c, user_id, ws)
    if not tasks:
        return  # no goals set, skip silently

    day_name = today.strftime("%A")
    bullets = "\n".join(f"  {t['position']}. {t['title']}" for t in tasks)
    weekday_emojis = {
        "Monday": "🌱", "Tuesday": "🔥", "Wednesday": "💪",
        "Thursday": "⚡", "Friday": "🎯", "Saturday": "🌟", "Sunday": "☀️",
    }
    emoji = weekday_emojis.get(day_name, "📅")

    text = (
        f"{emoji} *Good morning!* It's *{day_name}*.\n\n"
        f"Here are your habits for today:\n\n{bullets}\n\n"
        "Have a productive day! I'll check in tonight at *9 PM* 🌙"
    )
    try:
        await application.bot.send_message(
            chat_id=user_id, text=text, parse_mode="Markdown"
        )
    except Exception as e:
        logger.warning(f"morning_push failed for {user_id}: {e}")


# ─────────────────────────────────────────────
#  Evening check-in  (called by scheduler)
# ─────────────────────────────────────────────
async def evening_checkin(user_id: int):
    today = date.today()
    ws = week_monday(today)
    async with db_pool.acquire() as c:
        tasks = await get_active_tasks(c, user_id, ws)
        if not tasks:
            return
        # upsert a checkin row for each task / today
        for t in tasks:
            await c.execute(
                """
                INSERT INTO checkins(user_id, task_id, checkin_date, done)
                VALUES($1,$2,$3,FALSE)
                ON CONFLICT(task_id, checkin_date) DO NOTHING
                """,
                user_id, t["id"], today,
            )
        checkins = await get_checkins_for_day(c, user_id, today)

    kb = checkin_keyboard(checkins, today)
    try:
        await application.bot.send_message(
            chat_id=user_id,
            text=(
                f"🌙 *Evening check-in!*\n\n"
                f"How did *{today.strftime('%A, %d %b')}* go?\n"
                "Tap each habit you completed, then press *Save & Write Journal*."
            ),
            parse_mode="Markdown",
            reply_markup=kb,
        )
    except Exception as e:
        logger.warning(f"evening_checkin failed for {user_id}: {e}")


# ─────────────────────────────────────────────
#  Callback: toggle check-in tick
# ─────────────────────────────────────────────
async def cb_toggle_checkin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    _, ci_id, day_iso = query.data.split("|")
    ci_id = int(ci_id)
    day = date.fromisoformat(day_iso)

    async with db_pool.acquire() as c:
        await c.execute(
            "UPDATE checkins SET done = NOT done WHERE id=$1", ci_id
        )
        checkins = await get_checkins_for_day(c, update.effective_user.id, day)

    kb = checkin_keyboard(checkins, day)
    await query.edit_message_reply_markup(reply_markup=kb)


# ─────────────────────────────────────────────
#  Callback: start journal prompt
# ─────────────────────────────────────────────
async def cb_journal_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    _, day_iso = query.data.split("|")
    day = date.fromisoformat(day_iso)
    user_id = update.effective_user.id

    # summarise what was ticked
    async with db_pool.acquire() as c:
        checkins = await get_checkins_for_day(c, user_id, day)

    done_count = sum(1 for ci in checkins if ci["done"])
    total = len(checkins)

    # Build summary
    lines = []
    for ci in checkins:
        lines.append(("✅" if ci["done"] else "❌") + " " + ci["title"])
    summary = "\n".join(lines)

    await query.edit_message_text(
        f"📊 *{day.strftime('%A, %d %b')} – Summary*\n\n"
        f"{summary}\n\n"
        f"*{done_count}/{total}* habits completed.\n\n"
        "✍️ Now write a quick journal entry for today – how did it go? "
        "What made it easy or hard? _(or type /skip to skip)_",
        parse_mode="Markdown",
    )
    # stash the date so the journal handler knows which day to save
    context.user_data["pending_journal_date"] = day_iso
    return JOURNAL_INPUT


# ─────────────────────────────────────────────
#  Journal text received  (from ConversationHandler)
# ─────────────────────────────────────────────
async def journal_received(update: Update, context: ContextTypes.DEFAULT_TYPE):
    day_iso = context.user_data.pop("pending_journal_date", None)
    if not day_iso:
        return ConversationHandler.END

    day = date.fromisoformat(day_iso)
    ws = week_monday(day)
    user_id = update.effective_user.id
    entry = update.message.text.strip()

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
        "📔 Journal saved! Great work reflecting on your day. See you tomorrow 🌅",
    )
    return ConversationHandler.END


async def cmd_skip_journal(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.pop("pending_journal_date", None)
    await update.message.reply_text("⏭️ Journal skipped. See you tomorrow!")
    return ConversationHandler.END


# ─────────────────────────────────────────────
#  /mystats
# ─────────────────────────────────────────────
async def cmd_mystats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    today = date.today()
    ws = week_monday(today)
    we = ws + timedelta(6)

    async with db_pool.acquire() as c:
        tasks = await get_active_tasks(c, user_id, ws)
        if not tasks:
            await update.message.reply_text(
                "📭 No habits set for this week yet. Use /setgoals to get started!"
            )
            return

        # Fetch all check-ins for this week
        all_cis = await c.fetch(
            """
            SELECT c.task_id, c.checkin_date, c.done, t.title
            FROM checkins c
            JOIN tasks t ON t.id = c.task_id
            WHERE c.user_id=$1
              AND c.checkin_date >= $2
              AND c.checkin_date <= $3
            ORDER BY c.checkin_date, t.position
            """,
            user_id, ws, we,
        )

    # Per-task totals
    task_stats: dict[int, dict] = {
        t["id"]: {"title": t["title"], "done": 0, "total": 0}
        for t in tasks
    }
    for ci in all_cis:
        tid = ci["task_id"]
        if tid in task_stats:
            task_stats[tid]["total"] += 1
            if ci["done"]:
                task_stats[tid]["done"] += 1

    total_done = sum(s["done"] for s in task_stats.values())
    total_possible = sum(s["total"] for s in task_stats.values())

    days_elapsed = min((today - ws).days + 1, 7)
    overall_bar = stats_progress_bar(total_done, total_possible)

    lines = [
        f"📊 *Week of {ws.strftime('%d %b')} – {we.strftime('%d %b')}*",
        f"Day *{days_elapsed}/7*\n",
        f"🏆 Overall:  {overall_bar}\n",
        "─────────────────────",
    ]
    for s in task_stats.values():
        bar = stats_progress_bar(s["done"], s["total"])
        lines.append(f"• *{s['title']}*\n  {bar}  ({s['done']}/{s['total']} days)")

    # Journal inline buttons for this week
    async with db_pool.acquire() as c:
        journals = await c.fetch(
            "SELECT journal_date FROM journals WHERE user_id=$1 AND week_start=$2 ORDER BY journal_date",
            user_id, ws,
        )

    text = "\n".join(lines)
    if journals:
        text += "\n\n📔 *Journals this week* (tap to read):"
        kb_rows = [[InlineKeyboardButton(
            j["journal_date"].strftime("%A %d %b"),
            callback_data=f"readj|{j['journal_date'].isoformat()}",
        )] for j in journals]
        kb = InlineKeyboardMarkup(kb_rows)
        await update.message.reply_text(text, parse_mode="Markdown", reply_markup=kb)
    else:
        await update.message.reply_text(text, parse_mode="Markdown")


# ─────────────────────────────────────────────
#  /history
# ─────────────────────────────────────────────
async def cmd_history(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    async with db_pool.acquire() as c:
        weeks = await c.fetch(
            "SELECT id, week_start FROM weeks WHERE user_id=$1 ORDER BY week_start DESC LIMIT 20",
            user_id,
        )
    if not weeks:
        await update.message.reply_text("📭 No history yet. Complete at least one week first!")
        return

    kb_rows = [[InlineKeyboardButton(
        f"Week of {w['week_start'].strftime('%d %b %Y')}",
        callback_data=f"hist|{w['week_start'].isoformat()}",
    )] for w in weeks]
    await update.message.reply_text(
        "🗓 *Your past weeks* – tap one to see stats:",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(kb_rows),
    )


async def cb_history_week(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    _, ws_iso = query.data.split("|")
    ws = date.fromisoformat(ws_iso)
    we = ws + timedelta(6)
    user_id = update.effective_user.id

    async with db_pool.acquire() as c:
        tasks = await get_active_tasks(c, user_id, ws)
        all_cis = await c.fetch(
            """
            SELECT c.task_id, c.done, t.title
            FROM checkins c
            JOIN tasks t ON t.id = c.task_id
            WHERE c.user_id=$1
              AND c.checkin_date >= $2
              AND c.checkin_date <= $3
            """,
            user_id, ws, we,
        )
        journals = await c.fetch(
            "SELECT journal_date FROM journals WHERE user_id=$1 AND week_start=$2 ORDER BY journal_date",
            user_id, ws,
        )

    task_stats: dict[int, dict] = {
        t["id"]: {"title": t["title"], "done": 0, "total": 0}
        for t in tasks
    }
    for ci in all_cis:
        tid = ci["task_id"]
        if tid in task_stats:
            task_stats[tid]["total"] += 1
            if ci["done"]:
                task_stats[tid]["done"] += 1

    total_done = sum(s["done"] for s in task_stats.values())
    total_possible = sum(s["total"] for s in task_stats.values())
    overall_bar = stats_progress_bar(total_done, total_possible)

    lines = [
        f"📊 *Week of {ws.strftime('%d %b')} – {we.strftime('%d %b %Y')}*\n",
        f"🏆 Overall:  {overall_bar}\n",
        "─────────────────────",
    ]
    for s in task_stats.values():
        bar = stats_progress_bar(s["done"], s["total"])
        lines.append(f"• *{s['title']}*\n  {bar}  ({s['done']}/{s['total']} days)")

    text = "\n".join(lines)
    kb_rows = []
    if journals:
        text += "\n\n📔 *Journals* (tap to read):"
        kb_rows = [[InlineKeyboardButton(
            j["journal_date"].strftime("%A %d %b"),
            callback_data=f"readj|{j['journal_date'].isoformat()}",
        )] for j in journals]

    kb_rows.append([InlineKeyboardButton("« Back to list", callback_data="hist_back")])
    await query.edit_message_text(
        text,
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(kb_rows),
    )


async def cb_history_back(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user_id = update.effective_user.id
    async with db_pool.acquire() as c:
        weeks = await c.fetch(
            "SELECT id, week_start FROM weeks WHERE user_id=$1 ORDER BY week_start DESC LIMIT 20",
            user_id,
        )
    kb_rows = [[InlineKeyboardButton(
        f"Week of {w['week_start'].strftime('%d %b %Y')}",
        callback_data=f"hist|{w['week_start'].isoformat()}",
    )] for w in weeks]
    await query.edit_message_text(
        "🗓 *Your past weeks* – tap one to see stats:",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(kb_rows),
    )


# ─────────────────────────────────────────────
#  /journals
# ─────────────────────────────────────────────
async def cmd_journals(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    async with db_pool.acquire() as c:
        journals = await c.fetch(
            """
            SELECT journal_date, week_start
            FROM journals
            WHERE user_id=$1
            ORDER BY journal_date DESC
            LIMIT 30
            """,
            user_id,
        )
    if not journals:
        await update.message.reply_text(
            "📭 No journal entries yet. They appear after evening check-ins."
        )
        return
    kb_rows = [[InlineKeyboardButton(
        j["journal_date"].strftime("%A, %d %b %Y"),
        callback_data=f"readj|{j['journal_date'].isoformat()}",
    )] for j in journals]
    await update.message.reply_text(
        "📔 *Your Journals* – tap a date to read:",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(kb_rows),
    )


async def cb_read_journal(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    _, day_iso = query.data.split("|")
    day = date.fromisoformat(day_iso)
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


# ─────────────────────────────────────────────
#  /download  – export everything as text
# ─────────────────────────────────────────────
async def cmd_download(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    async with db_pool.acquire() as c:
        weeks = await c.fetch(
            "SELECT id, week_start FROM weeks WHERE user_id=$1 ORDER BY week_start",
            user_id,
        )
        all_journals = await c.fetch(
            "SELECT journal_date, entry FROM journals WHERE user_id=$1 ORDER BY journal_date",
            user_id,
        )
        all_cis = await c.fetch(
            """
            SELECT c.checkin_date, c.done, t.title, w.week_start
            FROM checkins c
            JOIN tasks t ON t.id = c.task_id
            JOIN weeks w ON w.id = t.week_id
            WHERE c.user_id=$1
            ORDER BY c.checkin_date, t.position
            """,
            user_id,
        )

    buf = io.StringIO()
    buf.write(f"Habit Tracker Export – User {user_id}\n")
    buf.write(f"Generated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}\n")
    buf.write("=" * 50 + "\n\n")

    # Group check-ins by week
    from collections import defaultdict
    week_cis: dict[str, list] = defaultdict(list)
    for ci in all_cis:
        week_cis[ci["week_start"].isoformat()].append(ci)

    journal_map = {j["journal_date"].isoformat(): j["entry"] for j in all_journals}

    for w in weeks:
        ws = w["week_start"]
        we = ws + timedelta(6)
        buf.write(f"WEEK: {ws.strftime('%d %b')} – {we.strftime('%d %b %Y')}\n")
        buf.write("-" * 40 + "\n")

        # Group by day
        day_cis: dict[str, list] = defaultdict(list)
        for ci in week_cis[ws.isoformat()]:
            day_cis[ci["checkin_date"].isoformat()].append(ci)

        for day_iso in sorted(day_cis):
            day = date.fromisoformat(day_iso)
            buf.write(f"\n  {day.strftime('%A %d %b')}\n")
            for ci in day_cis[day_iso]:
                mark = "✅" if ci["done"] else "❌"
                buf.write(f"    {mark} {ci['title']}\n")
            if day_iso in journal_map:
                buf.write(f"\n  Journal:\n    {journal_map[day_iso]}\n")

        buf.write("\n")

    buf.seek(0)
    fname = f"habits_{user_id}_{date.today().isoformat()}.txt"
    await update.message.reply_document(
        document=io.BytesIO(buf.getvalue().encode()),
        filename=fname,
        caption="📦 Here's your full habit tracker history!",
    )


# ─────────────────────────────────────────────
#  Scheduler setup
# ─────────────────────────────────────────────
async def schedule_all_users():
    """
    Schedule morning (08:00 UTC) and evening (21:00 UTC) jobs for every user.
    Re-runs on startup; duplicates are ignored because job ids are stable.
    """
    if not db_pool:
        return
    async with db_pool.acquire() as c:
        users = await c.fetch("SELECT user_id FROM users")

    for row in users:
        uid = row["user_id"]
        _add_user_jobs(uid)


def _add_user_jobs(user_id: int):
    morning_id = f"morning_{user_id}"
    evening_id = f"evening_{user_id}"
    if not scheduler.get_job(morning_id):
        scheduler.add_job(
            morning_push, "cron", hour=8, minute=0,
            args=[user_id], id=morning_id, replace_existing=True,
        )
    if not scheduler.get_job(evening_id):
        scheduler.add_job(
            evening_checkin, "cron", hour=21, minute=0,
            args=[user_id], id=evening_id, replace_existing=True,
        )


# ─────────────────────────────────────────────
#  Wire up all handlers
# ─────────────────────────────────────────────
# Goals conversation
goals_conv = ConversationHandler(
    entry_points=[CommandHandler("setgoals", cmd_setgoals)],
    states={GOALS_INPUT: [MessageHandler(filters.TEXT & ~filters.COMMAND, goals_received)]},
    fallbacks=[CommandHandler("cancel", cmd_cancel)],
    per_user=True,
    per_chat=True,
)

# Journal conversation (triggered by inline button, text reply is the journal)
journal_conv = ConversationHandler(
    entry_points=[CallbackQueryHandler(cb_journal_start, pattern=r"^journal_start\|")],
    states={
        JOURNAL_INPUT: [
            MessageHandler(filters.TEXT & ~filters.COMMAND, journal_received),
            CommandHandler("skip", cmd_skip_journal),
        ]
    },
    fallbacks=[CommandHandler("cancel", cmd_cancel)],
    per_user=True,
    per_chat=True,
)

application.add_handler(CommandHandler("start", cmd_start))
application.add_handler(CommandHandler("mystats", cmd_mystats))
application.add_handler(CommandHandler("history", cmd_history))
application.add_handler(CommandHandler("journals", cmd_journals))
application.add_handler(CommandHandler("download", cmd_download))
application.add_handler(goals_conv)
application.add_handler(journal_conv)
application.add_handler(CallbackQueryHandler(cb_toggle_checkin, pattern=r"^ci\|"))
application.add_handler(CallbackQueryHandler(cb_history_week, pattern=r"^hist\|"))
application.add_handler(CallbackQueryHandler(cb_history_back, pattern=r"^hist_back$"))
application.add_handler(CallbackQueryHandler(cb_read_journal, pattern=r"^readj\|"))


# ─────────────────────────────────────────────
#  Lifespan (startup / shutdown)
# ─────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app):
    global db_pool

    # Postgres
    db_pool = await asyncpg.create_pool(DATABASE_URL)
    await db_setup()
    logger.info("Postgres connected and schema ready.")

    # Scheduler
    await schedule_all_users()
    scheduler.start()
    logger.info("Scheduler started.")

    # Telegram bot
    await application.initialize()
    await application.start()
    await application.bot.set_webhook(
        url=WEBHOOK_URL,
        secret_token=WEBHOOK_SECRET,
        allowed_updates=Update.ALL_TYPES,
    )
    logger.info(f"Webhook set → {WEBHOOK_URL}")

    yield

    scheduler.shutdown(wait=False)
    await application.stop()
    await application.shutdown()
    await db_pool.close()


# ─────────────────────────────────────────────
#  HTTP routes
# ─────────────────────────────────────────────
async def telegram_webhook(request: Request) -> Response:
    if request.headers.get("X-Telegram-Bot-Api-Secret-Token") != WEBHOOK_SECRET:
        return Response(status_code=403)
    data = await request.json()
    update = Update.de_json(data, application.bot)
    await application.update_queue.put(update)
    return Response()


async def health(request: Request) -> PlainTextResponse:
    return PlainTextResponse("ok")


starlette_app = Starlette(
    routes=[
        Route("/", health, methods=["GET"]),
        Route(WEBHOOK_PATH, telegram_webhook, methods=["POST"]),
    ],
    lifespan=lifespan,
)
