# Lazygram shortest syntax in Python

`ll-py` supports both its ordinary Python library API and the canonical shortest-syntax DSL. A single source file can contain raw DSL, including `examples/shortest-syntax-bot.py`; the CLI selects DSL mode by source content and needs no paired `.lz` file. The idiomatic Python alternative remains decorators plus async `UpdateContext` helpers. The launcher starts the bot after a Python entrypoint evaluates; do not call `run()` or `start()` from a launched Python entrypoint.

## Raw DSL source files

Run a one-file DSL bot directly with the repository's official launcher. The
source keeps Python's native `.py` extension; it contains only shortest
syntax—no imports, `Bot` construction, `run()` call, or `.lz` companion is
needed. The launcher parses the selected file and starts polling/webhook
runtime automatically:

```sh
export TELEGRAM_BOT_TOKEN='...'
PYTHONPATH=src python -m ll_py.cli examples/shortest_dsl_bot.py
```

The Telegram method catalog, positional parameter schema, and nested object-field definitions are fetched from `https://raw.githubusercontent.com/ll-tg/api/main/api.min.json`, normalized and cached in process memory by `src/ll_py/api.py`. `src/ll_py/shortest.py` uses that runtime schema for collision-aware route aliases, schema order, required/extra argument checks, and recursive object and array validation. The schema is not bundled or persisted. Direct Telegram event names, payload filters, placeholders, inline replies, typed media sequences, JSON values, keyboard/poll/album shorthands, modifiers, and safe local uploads are also supported. Internal spool and `FileStore` persistence use Python's native marshal encoding rather than JSON. Telegram API requests and responses still use JSON as required by the Telegram wire protocol. The DSL runner defaults its upload root to the source file's directory; an explicit `[telegram].file_root` overrides it. See `examples/shortest_features_bot.py` for a raw `.py` feature tour.

Native block declarations are host-language-only: ll-py parses and executes Python (`@py`) blocks, and rejects foreign-language declarations and `language:name` targets rather than permission-gating or running them. Python blocks require explicit permission, for example `PYTHONPATH=src python -m ll_py.cli --allow-block py:bot path/to/bot.py`; dependencies in `requires` are validated as declarations, not automatically provisioned. No block grants belong in the source file.

```python
import os
from ll_py import Bot

bot = Bot.from_token(os.environ["TELEGRAM_BOT_TOKEN"], file_root="assets")

@bot.route("/start")             # exact full payload
async def start(ctx):
    await ctx.send("Welcome")

@bot.text()                      # any non-command message text
async def echo(ctx):
    await ctx.reply(ctx.interpolate("You wrote: {text}"))
```

Run either a single file through the repository launcher, for example `PYTHONPATH=src python -m ll_py.cli main.py` or `PYTHONPATH=src python -m ll_py.cli bot.py`. Either file can also be selected alone; neither imports or requires the other. For a custom entrypoint, export a module-level `bot` or `build_bot(config)`. Direct library programs may still call `bot.run(...)` themselves.

## Routes, events, and context

`@bot.route("/ask")` matches the exact full payload. `@bot.command("start")` is the familiar command helper: it matches `/start` and `/start@botname`, including a trailing argument string. `@bot.text("ping")` is an exact non-command text match; `@bot.text()` catches non-command text. Thus use `route` when full-payload equality is required, and `command` when token-style command matching is desired.

All Telegram update event names decoded by this port can be registered directly with `@bot.on(name)` or `@bot.event(name)`: `message`, `edited_message`, `channel_post`, `edited_channel_post`, `business_message`, `edited_business_message`, `callback_query`, `inline_query`, `chosen_inline_result`, `shipping_query`, `pre_checkout_query`, `my_chat_member`, `chat_member`, `chat_join_request`, `poll`, `poll_answer`, `message_reaction`, `message_reaction_count`, `chat_boost`, `removed_chat_boost`, `business_connection`, `purchased_paid_media`, `deleted_business_messages`, `guest_message`, `widget_query`, `shared_widget_query`, `managed_bot`, `subscription`, and `stopped_message_generation`.

`@bot.on("poll_answer", payload="...")` matches an exact extracted scalar. Callback and inline-query registrations also have decorators: `@bot.callback_query("approve")` and `@bot.inline_query("cats")`. Event payload extraction checks `data`, `query`, `id`, `user_id`, `chat_id`, then `invoice_payload`; which values exist depends on the Telegram update type. `text` routes apply to ordinary message text, not callback data or slash commands. Registered routes are exact except for the intentionally token-based `command` helper.

`ctx.text`, `ctx.chat_id`, `ctx.update`, `ctx.field(name)`, and `ctx.interpolate("{field}")` expose the update context. Compatibility scalar names include `text`, `chat_id`, `callback_query_id`, `inline_query_id`, `shipping_query_id`, `pre_checkout_query_id`, `event_id`, `update_id`, `user_id`, `message_id`, `data`, `query`, `invoice_payload`, and `<event_name>_id` when present. Arbitrary nested mappings and arrays are also addressable, for example `{message.chat.id}` and `{message.entities[0].type}`. Missing paths raise `ValueError`.

## Method-free Telegram actions

For the canonical method-free API route surface, write route names as Python helper calls rather than Telegram method names. Examples:

```python
await ctx.send("Hello", "mute", "HTML")
await ctx.photo("Photo", "https://example.com/photo.jpg")   # caption, then media
await ctx.document("Manual", "manual.pdf")
await ctx.location(16.8409, 96.1735)                          # latitude, longitude
await ctx.poll("Tea?", ["Yes", "No"])
await ctx.edit("Updated", 12345, 7)
await ctx.reply("Reply to the incoming message")
await ctx.forward()
await ctx.copy()
await ctx.album(media_group(("photo", "https://example.com/a.jpg"),
                            ("video", "BAACAg")))
await ctx.callback_query("Received", "alert")
await ctx.inline_query([])
await ctx.webhook("https://example.com/hook")
await ctx.off()
await ctx.ban(67890)
await ctx.count(12345)
```

The route helpers mirror canonical route names (`photo`, `document`, `location`, `edit`, `poll`, `album`, `reply`, `forward`, `copy`, `webhook`, `off`, `ban`, `count`, and event response routes). In Python, `/send` is `ctx.send(text, ...)`; compact `[Label:callback, ...]` keyboard pairs become a list of strings such as `ctx.send("Choose", ["Yes:yes", "No:no"])`, or use `ctx.keyboard("Choose", "Yes:yes", "No:no")`. Use `inline_keyboard(...)`, `poll_options(...)`, and `media_group(...)` for explicit construction.

Every route can be resolved from a supplied remotely fetched `ll-tg/api` schema. Parameter values then follow the schema's declared order, with context chat ID inferred when the full positional list omits that required field. Pass a schema to `Bot.from_token(..., schema=schema)` (for example `schema=fetch_schema()`) to enable the complete generated method catalog, collision-aware short names, schema parameter checks, and generic positional profiles. Without a schema, native Python API helpers retain built-in aliases/common profiles; raw DSL execution fetches the current full schema at runtime. The schema is validated and cached in process memory for one hour only; no schema/catalog JSON or generated schema data is stored in the repository or on disk. A network/schema failure is surfaced clearly instead of silently falling back to stale metadata. Use `PYTHONPATH=src python -m ll_py.cli api-schema-check` to check the remote source. Some common actions have explicit order: `/location` is latitude then longitude; media helpers take caption then media; `/edit` is updated text then the two identifiers; `/ban` takes the target user ID and uses the current chat.

Compatibility methods remain available: `ctx.action("sendMessage", ...)` and `ctx.call("sendMessage", ...)` are not the shortest route spelling. `ctx.action` supports established send aliases and `HTML`, `MARKDOWN`, `MARKDOWNV2`, `mute`/`silent`/`quiet`, `unmute`/`notify`, plus `pin`; modifiers may be in any order. Pin sends first and then pins the returned message, suppressing pin notification when mute is active. `ctx.actions(...)` / `ctx.sequence(...)` execute action descriptors in order and stop at the first error. Snake-case API names normalize to Telegram camelCase. Reply/forward/copy use the triggering message context.

`callback_query` response values are text plus optional `alert`; the callback ID is filled from the update. `inline_query` takes a results list (0–50 entries) and fills the inline query ID from context. These response shortcuts need their corresponding update types.

## Config and safe local uploads

Configure `file_root` via `Bot.from_token(..., file_root="assets")` or `[telegram].file_root` in TOML. A local path must be relative to that root. Absolute paths, `..` traversal, symlink escapes, non-regular files, and individual files over 16 MiB are rejected. The restriction applies to direct upload values and local paths nested in media-group JSON; remote URLs and Telegram file IDs are sent as ordinary values. Uploading a local file without `file_root` is rejected. Keep the upload root narrow and application-owned.

`src/launcher/main.py` and `src/launcher/bot.py` are independent launcher entrypoints in this repository. The launcher selects one source file and owns runtime startup, mode, listen address, webhook path, and enabled TLS configuration. See [deployment](DEPLOYMENT.md) for config precedence and operational options.

## Scope and known gaps from the canonical reference

Non-`@language {}` source features in the shortest-syntax guide are implemented: one canonical method-free route per bundled API operation, positional schema validation (including recursive object/array shapes), direct Telegram event routes and payload filters, scalar and arbitrary nested context placeholders, escaped/multiline quoted strings, JSON values, inline keyboard/poll/album/media-sequence shorthands, ordered message modifiers, context reply/forward/copy shortcuts, callback/inline-query responses, and safe local multipart uploads. The checked-in parser tests exercise these areas and verify all 192 slash-route aliases against the 194-method bundled catalog.

Durable spool replay truncates an incomplete final frame to the last complete frame and synchronizes that repair before future appends. Complete but malformed frames still raise rather than being silently discarded. Startup drains recovered records into the bounded in-memory queue before accepting new transport updates; blocking admission lets workers make room without discarding a recovered backlog larger than queue capacity.

Remaining applicable runtime gaps include the daemon's Lua policy hooks (especially policy routing and rate decisions), configuration-integrated ACL/audit policy and durable ACL rules, broader cluster membership/failover and shared queues, process-level worker supervision, automatic package provisioning for `requires`, and wrappers for every Telegram inline-keyboard button variant. TLS certificate and configured CA files are reloaded automatically for new connections. The port does provide a basic single-owner file lease for polling, configurable retry base and dead-letter size limits, and a configurable metrics path; retry exponential growth still has a fixed attempt ceiling. `requires` declarations are checked against installed distributions but packages are not provisioned. Python library command helpers retain token-based command matching; use exact route matching when exact whole-payload equality is needed.

Run tests with `python3 -m unittest discover -s tests -v`.
