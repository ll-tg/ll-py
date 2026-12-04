# lazygram Python API

Import `Bot` from `ll_py`. The launcher starts a selected entrypoint after evaluation, so entrypoint code does not call `run()` or `start()`.

## Routes and update context

```python
from ll_py import Bot

bot = Bot.from_token("BOT_TOKEN")

@bot.route("/start")
async def start(ctx):
    await ctx.send("Welcome")

@bot.text("ping")
async def ping(ctx):
    await ctx.reply("pong")

@bot.text()
async def echo(ctx):
    await ctx.send(ctx.interpolate("Echo: {text}"))

@bot.event("callback_query", payload="approve")
async def approve(ctx):
    await ctx.callback_query("Approved", "alert")
```

`route(pattern)` matches the exact entire update payload, including slash commands. `command("start")` / `on_command("/start")` are token-based convenience decorators that also accept `/start@botname` and trailing arguments. `text` / `on_text` accept an optional exact string; no pattern matches non-command message text. `on`, `event`, and `on_event` accept any Telegram update event name and optionally an exact extracted payload. `callback_query` and `inline_query` are convenience decorators. Command routes keep token-based compatibility; use `route` for canonical full-payload equality.

All currently decoded canonical Telegram update names are accepted by the direct event API: `message`, `edited_message`, `channel_post`, `edited_channel_post`, `business_message`, `edited_business_message`, `callback_query`, `inline_query`, `chosen_inline_result`, `shipping_query`, `pre_checkout_query`, `my_chat_member`, `chat_member`, `chat_join_request`, `poll`, `poll_answer`, `message_reaction`, `message_reaction_count`, `chat_boost`, `removed_chat_boost`, `business_connection`, `purchased_paid_media`, `deleted_business_messages`, `guest_message`, `widget_query`, `shared_widget_query`, `managed_bot`, `subscription`, and `stopped_message_generation`.

`ctx.text`, `ctx.chat_id`, and `ctx.update` are available. `ctx.field(name)` reads compatibility scalar fields; `ctx.interpolate("Hello {text}")` expands scalar values and raises if a requested value is missing. Nested mappings and arrays are addressable with dotted keys and zero-based indexes, such as `{message.chat.id}` and `{message.entities[0].type}`. Ordinary text matching does not apply to callback data or slash commands.

## Native method-free actions

Canonical method-free route names are exposed as native async helpers on `UpdateContext`. For example, `await ctx.photo("Caption", "https://example.com/photo.jpg")`, `await ctx.location(16.8409, 96.1735)`, `await ctx.edit("Updated", 12345, 7)`, `await ctx.poll("Tea?", ["Yes", "No"])`, `await ctx.reply("Threaded reply")`, `await ctx.forward()`, `await ctx.copy()`, `await ctx.album(media)`, `await ctx.ban(67890)`, and `await ctx.count(12345)`. Event replies are `ctx.callback_query(text, "alert")` and `ctx.inline_query(results)`; IDs come from the matching update. Empty inline results are accepted.

`ctx.send(text, ...)` is the `/send` equivalent; a list such as `["Yes:yes", "No:no"]` makes a one-row inline keyboard. `ctx.keyboard`, `inline_keyboard`, `poll_options`, and `media_group` are explicit native builders. Media shortcut order is caption then media; location order is latitude then longitude. `webhook` and `off` are API actions and do not switch the configured polling/webhook runtime mode.

With `schema=fetch_schema()` passed to `Bot.from_token`, route lookup and positional ordering use the generated method catalog and schema parameter order, including collision-safe long route names. A contextual `chat_id` is inferred when omitted from a required positional profile. Without a schema, built-in canonical aliases and common profiles work, while less-common generated routes may be unavailable and can use named `ctx.call(method, ...)` calls instead. `ctx.action(method, *args)` is retained as a compatibility API; `ctx.api_action("/photo", ...)` is the explicit method-free route entry point. Dynamic route names can also be called as `ctx.photo(...)`, `ctx.webhook(...)`, etc.

`ctx.action` recognizes `HTML`, `MARKDOWN`, `MARKDOWNV2`, `mute`/`silent`/`quiet`, `unmute`/`notify`, and `pin`. Modifiers may appear in any order. Pin sends first, then pins the returned message; mute also suppresses the pin notification. `ctx.actions(...)` and `ctx.sequence(...)` execute descriptors sequentially and stop on the first error. `ctx.call(method, **params)` invokes the synchronous client in a worker thread. Snake-case API method names normalize to Telegram camelCase. `ctx.reply`, `ctx.forward`, and `ctx.copy` use the triggering message context.

## Python package dependencies

Bot code uses the Python interpreter's ordinary import system: install libraries into the same environment that launches the bot, then `import` them in the `.py` entrypoint or its local modules. `requirements.txt` declares `requests` for the optional `examples/requests_bot.py` demonstration; install explicitly with `python -m pip install -r requirements.txt` when you want to run that example. The launcher never installs packages or executes `requires` declarations. The example isolates its HTTP helper in `examples/requests_support.py` and uses `asyncio.to_thread` so synchronous `requests` I/O does not block the bot event loop. The core framework itself remains standard-library-first, and this repository remains source-only rather than a published Python distribution.

## Runtime lifecycle, config, uploads

`await bot.start(mode="polling" | "webhook")`, `bot.stop()`, `await bot.shutdown()`, and `bot.run(...)` remain available for ordinary library programs. `stop()` is a synchronous signal suitable for callbacks; after a directly started runtime, await `shutdown()` to close transport, finish or cancel workers within the configured timeout, and release polling ownership. Polling leases are not acquired by webhook runtimes and are released if startup fails. Register periodic work before startup with `bot.every(every_seconds, callback)`; it returns the bot for chaining. The scheduler starts only after successful runtime startup, invokes callbacks first after one interval, awaits async callbacks, and continues after callback errors. Shutdown (including `run()` cleanup) cancels scheduler work and awaits active callbacks; startup rollback also stops the scheduler. Registration after startup raises `RuntimeError`. The separately exported `IntervalScheduler` offers the same process-local scheduling primitive through `add(every_seconds, callback)`, `start()`, and `await stop()`. These helpers are process-local interval timers; they do not provide persisted schedule configuration, cluster coordination, or cross-process execution. The launcher takes responsibility for startup when running a source file. The repository root `src/launcher/main.py` and `src/launcher/bot.py` are each standalone: invoke either with `PYTHONPATH=src python -m ll_py.cli src/launcher/main.py` or `PYTHONPATH=src python -m ll_py.cli src/launcher/bot.py`; neither depends on the other. A custom entrypoint exports `bot` or `build_bot(config)`. See [deployment](DEPLOYMENT.md).

Admission callbacks are native Python: `update_transform` can replace an update while preserving its `update_id`, `update_middleware` can return a replacement, `True`, or `False`/`None`, and `update_authorizer` can allow or reject. Invalid envelopes fail closed. When `Bot(acl=...)` is configured, it must grant principal `telegram` capability `telegram.receive` for inbound updates; ACL denials and audit persistence failures fail closed. `ACL` and `AuditLog` provide capability decisions with bounded in-memory entries and optional fsynced append-only audit records; ACL grants themselves are process-local and are not loaded from TOML. `LeaseCoordinator` provides a renewable, epoch-fenced single-owner lease; its default `FileLeaseBackend` requires a filesystem with working cross-process `flock` and atomic rename semantics. The polling runtime renews independently of Telegram long-poll requests. Duplicate update IDs are idempotent within the process-local deduplication window.

Configure `[telegram].file_root` in TOML or `Bot.from_token(..., file_root="assets")` for local multipart uploads. Local files must be relative to that root. Absolute paths, traversal, symlink escape, non-regular files, and files above 16 MiB are rejected. Telegram multipart method limits are also enforced per attachment: `sendPhoto` is capped at 10 MiB, other methods at 50 MiB. Nested media-group local files are converted to multipart attachments as well; remote URLs and Telegram file IDs remain strings. A local path without a configured root is rejected. Telegram API response bodies are limited to 8 MiB before JSON decoding.

The outbound Telegram API client serializes request starts through a per-client limiter. `[telegram].rate_limit_per_second` defaults to 30 requests/second; set it to `0` to disable pacing. Rate values must be finite and non-negative. Each `TelegramClient` instance has an independent limiter. `call(method, **params)` and `call_form(...)` send URL-encoded POST bodies; `call_get(...)` sends query-encoded GET requests (GET cannot upload local files). Their `call_checked`, `call_form_checked`, and `call_get_checked` variants require the schema and apply generated method/parameter validation before transport. Existing `call` also validates whenever a schema is available.

## Queue recovery and replay

The local durable spool is written before queue admission and replayed before fresh transport traffic. Worker failures use bounded exponential retries; exhausted records are written to the dead-letter queue before spool acknowledgement. `bot.dlq.records()` inspects dead letters and `bot.dlq.replay_into(bot.queue, limit=...)` re-admits only records that fit, atomically retaining the rest. For shared delivery, pass `shared_queue=SharedQueueCoordinator(node_id, members, FileSharedQueueBackend(directory))` to `Bot`; admission routes by FNV-1a consistent hashing and each node drains its durable inbox until the handler acknowledges the update. All participants must use the same directory on a filesystem with cross-process `flock` and durable append semantics, `members` is a static caller-provided snapshot, and there must be one active inbox consumer per node ID. Delivery is at-least-once: a crash between handling and acknowledgement can repeat work. Implement `SharedQueueBackend` for another shared durable service. Queue and audit files are operational data, not an application database; application state remains developer-owned through `Store`.

## Parity boundary

The bundled shortest-syntax schema supplies all supported slash routes and validates positional argument types, including nested object/array shapes; runtime API catalog resolution also accepts a caller-supplied schema. Deliberate non-parity items include Lua execution (foreign-language policy blocks remain rejected), dynamic heartbeat/member discovery and automatic failover of a failed node's inbox, process-level worker supervision, automatic dependency provisioning, persisted/cluster-coordinated scheduled tasks, persistent ACL-rule configuration, and wrappers for every Telegram inline-keyboard button variant. Python application dependencies are supported through the standard Python import environment and an illustrative `requests` requirements/example; this does not provision packages automatically. The file-backed shared queue supports statically configured multi-process routing only when its shared-filesystem contract is satisfied; it is not a general network coordinator. TLS client-certificate authentication and certificate/CA auto-reload, native callbacks, optional durable audit records, renewable single-owner leases, bounded deduplication, retries, dead-letter inspection/replay, configurable metrics paths, and crash-safe local spool recovery are implemented; these are implementation-specific runtime boundaries.


### Telegram API retry behavior

The API client makes one attempt and surfaces Telegram or transport failures; `TelegramAPIError` exposes `error_code`, `description`, `retry_after`, and `migrate_to_chat_id` where supplied by Telegram. The polling runtime is a specific exception: it retries `deleteWebhook` with cancellation-aware exponential backoff capped at 30 seconds and does not call `getUpdates` until webhook removal succeeds. Transport exception text redacts the bot token. Legacy `api_retry_attempts`/`api_retry_base` constructor/configuration knobs are retained for source compatibility but do not enable general API-call retries.
