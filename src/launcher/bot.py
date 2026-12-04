from ll_py import Bot
from ll_py.cli import _bot_from_config


def build_bot(config: dict) -> Bot:
    bot = _bot_from_config(config)

    @bot.command("start")
    async def start(ctx):
        await ctx.reply("Welcome to lazygram")

    @bot.text()
    async def echo(ctx):
        await ctx.reply(f"Echo: {ctx.text}")

    return bot
