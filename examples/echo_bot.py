import os

from ll_py import Bot

bot = Bot.from_token(os.environ["TELEGRAM_BOT_TOKEN"])


@bot.command("start")
async def start(ctx):
    await ctx.reply("Welcome to lazygram")


@bot.text()
async def echo(ctx):
    await ctx.reply(f"Echo: {ctx.text}")
