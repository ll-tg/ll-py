def install_default_routes(bot):
    @bot.command("start")
    async def start(ctx):
        await ctx.reply("Welcome to lazygram")

    @bot.text()
    async def echo(ctx):
        await ctx.reply(f"Echo: {ctx.text}")
