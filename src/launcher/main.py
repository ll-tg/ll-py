import os

from ll_py import Bot


def build_bot(config: dict) -> Bot:
    telegram = config.get("telegram", {})
    token = telegram.get("token") or os.environ.get("TELEGRAM_BOT_TOKEN")
    if not token:
        raise ValueError("set telegram.token or TELEGRAM_BOT_TOKEN")

    bot = Bot.from_token(
        token,
        api_base=telegram.get("api_base", "https://api.telegram.org"),
        api_timeout=telegram.get("api_timeout", 30.0),
        file_root=telegram.get("file_root"),
        polling_timeout=telegram.get("polling_timeout", 25),
        polling_offset_path=telegram.get("polling_offset_path"),
        workers=config.get("workers", 9),
        queue_capacity=config.get("queue_capacity", 1024),
        spool_path=config.get("spool_path"),
        dead_letter_path=config.get("dead_letter_path"),
        max_retries=config.get("max_retries", 5),
        webhook_secret=config.get("webhook_secret"),
    )

    @bot.command("start")
    async def start(ctx):
        await ctx.reply("Welcome to lazygram")

    @bot.text()
    async def echo(ctx):
        await ctx.reply(f"Echo: {ctx.text}")

    return bot
