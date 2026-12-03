import os

from ll_py import Bot


def build_bot(config: dict) -> Bot:
    token = config.get("telegram", {}).get("token") or os.environ.get("TELEGRAM_BOT_TOKEN")
    if not token:
        raise ValueError("set telegram.token or TELEGRAM_BOT_TOKEN")

    bot = Bot.from_token(token)

    @bot.command("start")
    async def start(ctx):
        await ctx.reply("Welcome to lazygram")

    @bot.text()
    async def echo(ctx):
        await ctx.reply(f"Echo: {ctx.text}")

    return bot
