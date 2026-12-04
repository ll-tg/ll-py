# ll-py Conformance Inventory

This matrix is derived from `lazygram/README.md`, `lazygram/docs/Shortest-Syntax.md`, the Rust shortest-syntax implementation, its unit tests, and the live `ll-tg/api` catalog. The target remains Python-only and loads the catalog at runtime from `https://raw.githubusercontent.com/ll-tg/api/main/api.min.json`.

## Feature inventory

| Feature family | Python target status | Permanent coverage |
|---|---|---|
| Exact slash-command routes and `text` routes | Implemented | `test_shortest_routes_and_context_placeholders_parse` |
| Direct Telegram event routes and payload filters | Implemented | `test_event_forms_dispatch_to_telegram_answers` |
| Collision-aware method-free route catalog | Implemented from live schema | live schema check and parser tests |
| Schema-order positional arguments and required/extra validation | Implemented | invalid-form and schema validation tests |
| Quoted, escaped, multiline, atom, numeric, boolean, null, JSON array/object values | Implemented | parser implementation; example parse checks |
| Scalar, dotted, and indexed nested update placeholders | Implemented | `test_nested_update_placeholders_support_objects_and_arrays` |
| `/send` and compact one-row inline keyboards | Implemented | parser and native helper tests |
| `/photo`, `/document`, `/video`, `/audio` caption-first media forms | Implemented | invalid reversed-order test |
| `/location`, `/poll`, `/album` typed media forms | Implemented | native helper and example parse checks |
| `|` sequential message/media sequences | Implemented | parser implementation and feature example |
| `HTML`, `MARKDOWN`, `MARKDOWNV2`, notification, and `pin` modifiers | Implemented | call-only pin/modifier regression test |
| `/reply`, `/forward`, `/copy`, `/edit`, `/ban`, `/count`, `/updates`, `/webhook`, `/off` | Implemented | parser/runtime implementation and examples |
| Callback-query and inline-query answer forms | Implemented | event dispatch regression test |
| Runtime local uploads, multipart encoding, file-root containment, size checks | Implemented | API client implementation |
| Remote schema validation, one-hour memory cache, no local catalog snapshot | Implemented | live fetch check |
| Polling/webhook lifecycle, polling-only leases, startup rollback and awaitable shutdown; TLS with certificate auto-reload, health/readiness/metrics, bounded queue, retries, spool/DLQ, storage | Implemented | `test_webhook_start_does_not_acquire_polling_lease`, `test_failed_polling_start_releases_lease`, `test_shutdown_waits_for_workers_and_releases_polling_lease`, `test_tls_certificates_reload_without_dropping_active_requests`; other runtime tests |
| Process-local interval scheduler integrated with Bot startup/shutdown | Implemented | `test_interval_scheduler_starts_once_and_awaits_callback_cleanup`, `test_bot_every_is_lifecycle_managed_and_shutdown_awaits_callbacks`; no persisted daemon schedule configuration or cluster coordination |
| Renewable/fenced file lease and polling heartbeat independent of long-poll duration | Implemented | `test_lease_concurrent_acquisition_has_one_owner`, `test_lease_renewal_expiry_and_stale_release_are_fenced`, `test_polling_lease_heartbeat_runs_during_long_poll_and_stops_on_loss` |
| Static-member shared durable inbox routing and Bot worker acknowledgement | Implemented with shared-filesystem contract | `test_shared_queue_routes_retries_and_recovers_unacknowledged_work`, `test_bot_runtime_drains_and_acknowledges_shared_inbox` |
| Python launcher UX and module-level `bot`/`build_bot(config)` entrypoints | Implemented | launcher import test and CLI help check |
| Python ecosystem dependencies through normal interpreter imports and explicit requirements manifest | Implemented for native Python code; no automatic installation | `requirements.txt`, `examples/requests_support.py`, optional dependency test |
| Python permission-gated native blocks | Implemented | permission regression test |
| Non-Python native blocks | Intentionally rejected by Python port | rejection behavior in parser |
| API GET/query, URL-encoded POST, and schema-checked calls | Implemented by `TelegramClient.call_get` / `call_form` and checked variants; form encoding is the default POST path | `test_api_get_form_checked_calls_and_structured_errors` |
| Per-client outbound request pacing | Implemented; default 30 requests/second; zero disables; independent client instances | API client limiter and API docs |
| API failure metadata and transport token redaction | Telegram code/description/retry-after/migration ID exposed; transport text redacts token | API client; structured errors regression test |
| Automatic Telegram API retries | Not implemented, matching canonical Go API client | Single-attempt behavior in `TelegramClient._request` |

## Verified remaining gaps

The Python port is not fully equivalent to the daemon. Its process-local interval scheduler is started and stopped with the Bot runtime, but does not provide persisted daemon schedule configuration, daemon service management, or cluster-coordinated scheduling. It does not execute the reference Lua policy hooks, discover/heartbeat cluster members dynamically, or automatically transfer a failed member's inbox during membership changes. Shared queues require a caller-supplied static member snapshot and a shared filesystem that honors cross-process `flock` and durable append; only one consumer may be active per node ID, and delivery is at-least-once. It also does not supervise worker processes, automatically provision `requires` packages, or wrap every Telegram inline-keyboard button variant. Python application code can use third-party packages through normal Python imports after the operator explicitly installs them; `requirements.txt` and `examples/requests_bot.py` demonstrate that path without changing runtime provisioning. ACL/audit utilities exist, but daemon-style policy integration and durable ACL-rule configuration are not present. The API client implements GET/query, URL-encoded POST, schema-checked calls, per-client pacing, and Telegram error metadata, but does not mirror Go's typed response object: successful API methods return their decoded `result`; raw Telegram response envelopes are not exposed. The client also lacks the Go client's multipart byte-size limit rules for Telegram method-specific upload limits; Python's local-file safety uses its own 16 MiB cap. These are API-transport residual differences. The Python port provides renewable fenced file leases, polling lease heartbeats, configurable queue retry/DLQ/metrics settings, native Python update middleware, and automatic TLS certificate/CA reload; these should not be conflated with the remaining daemon features.

## Shortest-syntax inventory

The parser accepts the canonical direct forms: `/route value...`, `text "reply"`, direct event names such as `callback_query` and `inline_query`, payload filters such as `callback_query:approve`, typed media after `|`, compact keyboard arrays, and bare modifiers. It rejects the removed `>`, `=>`, `route`, `handle`, `on`, `event:` prefixes, explicit method wrappers, named parameter assignments, malformed nesting, unknown routes/events, duplicate routes, reversed caption/media forms, and invalid required/type/collection values.

The live catalog currently validates 194 Telegram methods and 387 object definitions. All method-free routes are generated from that catalog at runtime; no checked-in API JSON snapshot is used.

## Verification status

Target verification completed: Python unit tests, source compilation, all raw Python-DSL examples parsed, CLI help, live schema fetch, and forbidden-file audit. The authoritative Rust reference test command was attempted but could not run because this sandbox lacks the external `protoc` executable required by `lazygram-bridge`; that is recorded as an environment blocker rather than a target implementation gap.
