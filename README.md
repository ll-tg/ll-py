# lazygram — Python port

`lazygram` is a Python 3.11+ Telegram bot framework. A single `.py` file may contain either ordinary Python bot code or raw canonical shortest-syntax DSL; the launcher detects the source form, so no paired `.lz` file is required. The upstream repository identity remains [`ll-tg/ll-py`](https://github.com/ll-tg/ll-py). This port is source-only; it does not build or publish a PyPI distribution.

## Source use and quick start

```sh
export TELEGRAM_BOT_TOKEN='...'
PYTHONPATH=src python -m ll_py.cli examples/shortest_routes_bot.py
PYTHONPATH=src python -m ll_py.cli examples/shortest_dsl_bot.py
```

`examples/shortest_dsl_bot.py` is intentionally raw Lazygram syntax despite its `.py` extension. Run it as a single file using the same ll-py launcher; no `.lz` companion, upstream checkout, or `lazygram` executable is needed. Native blocks are deny-by-default and require an explicit CLI grant such as `--allow-block py:bot`.

`examples/shortest-syntax-bot.py` is also a raw shortest-syntax source file (not Python wrapper code). Run it with `PYTHONPATH=src python -m ll_py.cli examples/shortest-syntax-bot.py` after configuring `TELEGRAM_BOT_TOKEN` (or a TOML token); the launcher detects the DSL from its contents, and the `.py` extension does not require a `.lz` companion. This invocation starts a real bot, so use the parser-only check below when validating syntax without Telegram credentials or network access.

```sh
PYTHONPATH=src python -c 'from pathlib import Path; from ll_py.shortest import parse; parse(Path("examples/shortest-syntax-bot.py").read_text())'
```

```python
from ll_py import Bot
import os

bot = Bot.from_token(os.environ["TELEGRAM_BOT_TOKEN"])

@bot.route("/start")
async def start(ctx):
    await ctx.send("Welcome to lazygram")

@bot.text("ping")
async def ping(ctx):
    await ctx.reply("pong")

@bot.text()
async def echo(ctx):
    await ctx.send(ctx.interpolate("Echo: {text}"))
```

For a bot file launched with `PYTHONPATH=src python -m ll_py.cli path/to/bot.py`, leave the constructed bot in a module-level `bot` variable as above; the launcher starts it automatically. The repository's `src/launcher/main.py` and `src/launcher/bot.py` are each independently selectable as launcher entrypoints, without needing the other file. Alternatively, define `build_bot(config)` and return a bot. The launcher supplies `config` and uses `mode`, `listen`, `webhook_path`, and enabled TLS settings from TOML; `LL_PY_MODE` and then `LAZYGRAM_MODE` provide the mode fallback. For ordinary direct library use, call `bot.run(...)` yourself. See DEPLOYMENT.md for the exact entrypoint contract and SHORTEST-PYTHON.md for route/send forms, context lookup, runtime coverage, and parity gaps; API.md documents the API. `examples/shortest_routes_bot.py` is a runnable launcher example.

## Runtime and task commands

Polling and webhook modes, bounded queueing, optional durable spool/dead-letter logs, retries, persisted polling offsets, health/readiness/metrics, TLS webhook support, reload hooks, TOML configuration, developer-owned storage, and optional remote Telegram schema retrieval are retained. Use Python's own module commands rather than Make, shell scripts, or another task runner:

```sh
PYTHONPATH=src python -m unittest discover -s "${LL_REPO_TESTS_DIR:?}/tests" -v
PYTHONPATH=src python -m compileall -q src/ll_py src/launcher examples/echo_bot.py examples/shortest_routes_bot.py
PYTHONPATH=src python -m ll_py.cli --help
```

Python API clients and raw DSL execution use the validated upstream Telegram schema fetched in memory from ll-tg/api; DSL route generation, positional mapping, required arguments, and type checking share that schema snapshot. The schema is bounded, cached in process memory only, and never written or vendored. Operational queue files are not an application database; application data remains developer-owned through the `Store` boundary.


### Telegram API schema

The runtime fetches and validates the current schema from `https://raw.githubusercontent.com/ll-tg/api/main/api.min.json`; it keeps the normalized catalog in process memory for up to one hour and does not persist or bundle it. Schema network/format failures are reported rather than hidden by stale data. Check connectivity and source validity with `PYTHONPATH=src python -m ll_py.cli api-schema-check`. JSON remains used for Telegram wire messages and JSON literals in the DSL; neither represents internal schema/catalog persistence.
