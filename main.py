import os
import logging
import asyncpg
import redis.asyncio as redis
from contextlib import asynccontextmanager
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response, PlainTextResponse
from starlette.routing import Route
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO
)
logger = logging.getLogger(__name__)

# --- Config from environment ---
BOT_TOKEN      = os.environ["BOT_TOKEN"]
WEBHOOK_URL    = os.environ["WEBHOOK_URL"]          # e.g. https://mybot.ethiodeploy.app/telegram
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "some-long-random-string")
WEBHOOK_PATH   = "/telegram"

# --- Database clients ---
db_pool: asyncpg.Pool | None = None
redis_client: redis.Redis | None = None

# --- Build the Application (NO polling / run_webhook here) ---
application = Application.builder().token(BOT_TOKEN).build()

# --- Handlers (identical to your old code) ---
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if db_pool:
        async with db_pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO users (user_id, username) VALUES ($1, $2) "
                "ON CONFLICT (user_id) DO UPDATE SET username = $2;",
                user.id, user.username,
            )
    total = await redis_client.incr("bot:total_starts") if redis_client else 0
    await update.message.reply_text(
        f"Hello, {user.first_name}! 👋\n"
        f"You are start number *{total}*.",
        parse_mode="Markdown",
    )

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text("/start – register\n/help – this message")

application.add_handler(CommandHandler("start", start))
application.add_handler(CommandHandler("help", help_command))

# --- Lifespan: connect DBs, initialize bot, set webhook ---
@asynccontextmanager
async def lifespan(app):
    global db_pool, redis_client

    # 1. Postgres
    if os.environ.get("DATABASE_URL"):
        db_pool = await asyncpg.create_pool(os.environ["DATABASE_URL"])
        async with db_pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY,
                    username TEXT,
                    first_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
        logger.info("Postgres connected.")

    # 2. Redis
    if os.environ.get("REDIS_URL"):
        redis_client = redis.from_url(os.environ["REDIS_URL"])
        logger.info("Redis connected.")

    # 3. Initialize the Telegram Application & register webhook
    await application.initialize()
    await application.start()
    await application.bot.set_webhook(
        url=WEBHOOK_URL,
        secret_token=WEBHOOK_SECRET,
        allowed_updates=Update.ALL_TYPES,
    )
    logger.info(f"Webhook registered at {WEBHOOK_URL}")

    yield  # <-- app is live

    # Shutdown
    await application.stop()
    await application.shutdown()
    if db_pool:    await db_pool.close()
    if redis_client: await redis_client.close()

# --- HTTP routes ---
async def telegram_webhook(request: Request) -> Response:
    # Reject anything that doesn't carry Telegram's secret header
    if request.headers.get("X-Telegram-Bot-Api-Secret-Token") != WEBHOOK_SECRET:
        return Response(status_code=403)
    data = await request.json()
    update = Update.de_json(data, application.bot)
    await application.update_queue.put(update)
    return Response()                       # return 200 immediately

async def health(request: Request) -> PlainTextResponse:
    return PlainTextResponse("ok")          # required by EthioDeploy

starlette_app = Starlette(
    routes=[
        Route("/",         health,             methods=["GET"]),
        Route(WEBHOOK_PATH, telegram_webhook,   methods=["POST"]),
    ],
    lifespan=lifespan,
)