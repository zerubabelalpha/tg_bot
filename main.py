import os
import logging
import asyncpg
import redis.asyncio as redis
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

# Enable logging
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO
)
logger = logging.getLogger(__name__)

# --- Database & Cache Clients (initialized on startup) ---
db_pool: asyncpg.Pool | None = None
redis_client: redis.Redis | None = None

async def post_init(application: Application) -> None:
    """Runs once when the bot starts. Sets up DB connections."""
    global db_pool, redis_client

    # 1. Connect to PostgreSQL
    db_url = os.environ.get("DATABASE_URL")
    if db_url:
        db_pool = await asyncpg.create_pool(db_url)
        async with db_pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY,
                    username TEXT,
                    first_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
        logger.info("PostgreSQL connected and users table ready.")
    else:
        logger.warning("DATABASE_URL not set. User persistence is disabled.")

    # 2. Connect to Redis
    redis_url = os.environ.get("REDIS_URL")
    if redis_url:
        redis_client = redis.from_url(redis_url)
        logger.info("Redis connected.")
    else:
        logger.warning("REDIS_URL not set. Caching/counters are disabled.")

async def post_shutdown(application: Application) -> None:
    """Clean up connections on shutdown."""
    if db_pool:
        await db_pool.close()
    if redis_client:
        await redis_client.close()

# --- Command Handlers ---
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /start: Save user to Postgres and increment a Redis counter."""
    user = update.effective_user

    # 1. Save / Update user in PostgreSQL
    if db_pool:
        async with db_pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO users (user_id, username) VALUES ($1, $2) "
                "ON CONFLICT (user_id) DO UPDATE SET username = $2;",
                user.id, user.username
            )

    # 2. Increment a global counter in Redis
    total_starts = 0
    if redis_client:
        total_starts = await redis_client.incr("bot:total_starts")

    # 3. Reply to the user
    reply_text = (
        f"Hello, {user.first_name}! 👋\n\n"
        f"I've saved you to the database.\n"
        f"You are start number **{total_starts}**."
    )
    await update.message.reply_text(reply_text, parse_mode="Markdown")

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Send a help message."""
    await update.message.reply_text(
        "Available commands:\n"
        "/start - Register and see the global start count\n"
        "/help - Show this message"
    )

# --- Main Application Setup ---
def main() -> None:
    """Start the bot using long polling as a Background Worker."""
    token = os.environ.get("BOT_TOKEN")
    if not token:
        raise ValueError("BOT_TOKEN environment variable is not set!")

    # Build the Application
    application = (
        Application.builder()
        .token(token)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    # Register handlers
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("help", help_command))

    # run_polling() is the correct method for a Background Worker.
    # It starts the long-polling loop and keeps the process alive.
    logger.info("Starting bot with long polling...")
    application.run_polling(allowed_updates=Update.ALL_TYPES)

if __name__ == "__main__":
    main()