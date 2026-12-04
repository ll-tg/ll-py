"""Example showing an optional third-party Python package in a bot."""

import os

from ll_py import Bot
from requests_support import fetch_status

bot = Bot.from_token(os.environ["TELEGRAM_BOT_TOKEN"])


@bot.command("status")
async def status(ctx):
    code = await fetch_status("https://example.com/")
    await ctx.reply(f"example.com returned HTTP {code}")
