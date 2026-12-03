"""Native Python examples for the canonical lazygram shortest route surface."""
import os

from ll_py import Bot, media_group, poll_options

bot = Bot.from_token(os.environ["TELEGRAM_BOT_TOKEN"], file_root="assets")


@bot.route("/start")
async def start(ctx):
    await ctx.send("Welcome to lazygram")


@bot.text("ping")
async def ping(ctx):
    await ctx.reply("pong")


@bot.text()
async def echo(ctx):
    await ctx.send(ctx.interpolate("You wrote: {text}"))


@bot.callback_query("approve")
async def approve(ctx):
    await ctx.callback_query("Approved", "alert")


@bot.command("shortest")
async def shortest(ctx):
    await ctx.send("<b>Quick answer</b>", "HTML", "mute", "pin")
    await ctx.photo("Caption first", "https://example.com/photo.jpg")
    await ctx.location(16.8409, 96.1735)
    await ctx.send("Choose", ["Yes:yes", "No:no"])
    await ctx.poll("Tea?", poll_options("Green", "Black"))
    await ctx.album(media_group(("photo", "https://example.com/a.jpg"),
                                ("video", "BAACAg")))


@bot.command("source")
async def reply_forward_copy(ctx):
    await ctx.reply("Threaded response")
    await ctx.forward()
    await ctx.copy()


@bot.inline_query()
async def search(ctx):
    # The native helper fills inline_query_id from the current update.
    await ctx.inline_query([])


@bot.on("shipping_query")
async def shipping(ctx):
    print(f"shipping query {ctx.field('shipping_query_id')}")
