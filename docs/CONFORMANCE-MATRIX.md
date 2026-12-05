# ll-py Conformance Inventory

This matrix records the Python implementation's current feature coverage and verification scope.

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
| `/photo`, `/document`, `/video`, `/audio`, `/animation`, `/voice` caption-first media forms | Implemented | media shortcut parser/runtime tests |
| `/location`, `/poll`, `/album` typed media forms | Implemented | native helper and example parse checks |
| `|` sequential message/media sequences | Implemented | parser implementation and feature example |
| `HTML`, `MARKDOWN`, `MARKDOWNV2`, notification, and `pin` modifiers | Implemented | call-only pin/modifier regression test |
| `/reply`, `/forward`, `/copy`, `/edit`, `/ban`, `/count`, `/updates`, `/webhook`, `/off` | Implemented | parser/runtime implementation and examples |
| Callback-query and inline-query answer forms | Implemented | event dispatch regression test |
| Runtime local uploads, multipart encoding, descriptor-anchored file-root containment, no-follow symlink checks, size checks | Implemented | `test_upload_reads_are_anchored_and_symlink_paths_are_rejected`; API client implementation |
| Remote schema validation, one-hour memory cache, no local catalog snapshot | Implemented | live fetch check |
| Polling/webhook lifecycle, polling-only leases, startup rollback and awaitable shutdown; TLS with certificate auto-reload, health/readiness/metrics, bounded queue, retries, spool/DLQ, storage | Implemented | `test_webhook_start_does_not_acquire_polling_lease`, `test_failed_polling_start_releases_lease`, `test_shutdown_waits_for_workers_and_releases_polling_lease`, `test_tls_certificates_reload_without_dropping_active_requests`; other runtime tests |
| Process-local interval scheduler integrated with Bot startup/shutdown | Implemented | `test_interval_scheduler_starts_once_and_awaits_callback_cleanup`, `test_bot_every_is_lifecycle_managed_and_shutdown_awaits_callbacks`; no persisted schedule configuration or cross-process coordination |
| Renewable/fenced file lease and polling heartbeat independent of long-poll duration | Implemented | `test_lease_concurrent_acquisition_has_one_owner`, `test_lease_renewal_expiry_and_stale_release_are_fenced`, `test_polling_lease_heartbeat_runs_during_long_poll_and_stops_on_loss` |
| Static-member shared durable inbox routing and Bot worker acknowledgement | Implemented with shared-filesystem contract | `test_shared_queue_routes_retries_and_recovers_unacknowledged_work`, `test_bot_runtime_drains_and_acknowledges_shared_inbox` |
| Python launcher UX and module-level `bot`/`build_bot(config)` entrypoints | Implemented | launcher import test and CLI help check |
| Runtime CLI overrides for `--webhook`/`--listen`, `--token`, and `--secret` | Implemented for Python-equivalent settings; explicit flags win, then environment, then TOML | `test_runtime_cli_overrides_map_to_python_config_and_win_precedence` |
| Python ecosystem dependencies through normal interpreter imports and explicit requirements manifest | Implemented for native Python code; no automatic installation | `requirements.txt`, `examples/requests_support.py`, optional dependency test |
| Python permission-gated native blocks | Implemented | permission regression test |
| Non-Python native blocks | Intentionally rejected by Python port | rejection behavior in parser |
| API GET/query, URL-encoded POST, JSON POST, in-memory multipart, checked update-mode tracking, and response envelopes | Implemented by `TelegramClient` transport methods and checked variants | API transport and update-mode regressions |
| Per-client outbound request pacing | Implemented; default 30 requests/second; zero disables; independent client instances | API client limiter and API docs |
| API failure metadata and transport token redaction | Telegram code/description/retry-after/migration ID exposed; transport text redacts token | API client; structured errors regression test |
| Automatic Telegram API retries | Not implemented | Single-attempt behavior in `TelegramClient._request` |
| Polling startup webhook clear | Implemented; retries `deleteWebhook` before `getUpdates` with cancellation-aware exponential backoff capped at 30 seconds | `test_polling_retries_webhook_clear_before_requesting_updates` |
| Telegram multipart per-attachment method limits and bounded response bodies | Implemented | `test_multipart_attachment_limits_match_telegram_method_semantics`, `test_telegram_response_body_is_bounded` |
| ACL-backed inbound `telegram.receive` authorization | Implemented; audit/ACL failures fail closed | `test_bot_acl_gates_telegram_update_admission_and_audits` |
| Readiness requires all workers and active transport | Implemented for webhook and polling modes | `test_readiness_requires_every_worker_and_the_selected_transport` |
| Absolute 5-second HTTP request-line plus header deadline; 16 KiB cap and separate body timeout | Implemented | `test_webhook_absolute_header_deadline_covers_request_line_and_not_body` |
| Unexpected asyncio worker-task replacement with bounded backoff and in-flight claim recovery | Implemented at task level; not OS-process supervision | `test_worker_task_supervisor_replaces_failed_worker` |

## Verified remaining gaps

Implementation limits include the following: the process-local interval scheduler starts and stops with the Bot runtime; like the inspected reference, it does not persist schedules or coordinate callbacks across processes. Python's fixed-delay callback cadence differs from the reference's ticker cadence when a callback runs longer than its interval. Lua policy execution and application-source hot reload are not implemented. Python worker recovery replaces asyncio tasks, not OS processes; handler workers still share the process. The cluster queue uses a static configured member list and does not dynamically discover nodes or transfer a failed node's inbox; the reference shared-inbox path is also static and has no such automatic transfer, while its explicit process-local cluster failover API is a separate mechanism not implemented here. Shared queues still require a filesystem that honors cross-process `flock` and durable append, only one consumer may be active per node ID, and delivery is at-least-once. Runtime CLI overrides cover the Python-equivalent listener, token, and secret settings; Go bridge/runner/mTLS flags have no direct Python equivalent. Python exposes compact one-row callback keyboards and arbitrary raw `reply_markup` mappings; named constructors for every Telegram button variant are not implemented, and the inspected reference does not provide those wrappers either. Automatic `requires` package provisioning is not provided: Python application code can use third-party packages through ordinary Python imports after the operator explicitly installs them; `requirements.txt` and `examples/requests_bot.py` demonstrate that path. ACL checks gate inbound `telegram.receive` admission, but ACL rules are not persisted/configured through the CLI. Systemd install/rolling-deploy/TLS-renewal helpers are not implemented; this is distinct from runtime TLS certificate/CA reload. The API client implements GET/query, URL-encoded POST, JSON POST, byte-backed multipart, schema-checked calls, per-client pacing, Telegram error metadata, method-specific multipart attachment limits, optional decoded response envelopes, and an 8 MiB response-body cap. Rooted local uploads are bounded to 50 MiB overall and additionally obey Telegram's 10 MiB photo and 50 MiB other-method limits. Descriptor-anchored upload opening prevents symlink/path replacement between validation and read on platforms supporting `dir_fd` and `O_NOFOLLOW`; other platforms reject local uploads rather than falling back to a racy path open. The launcher accepts both reference-style `[telegram]`/`[security]`/`[runtime]` configuration and legacy ll-py keys; it defaults to webhook mode when unspecified. The runtime also provides renewable fenced file leases and polling heartbeats; polling waits for a lease before Telegram requests, but lease loss still stops the Bot rather than reacquiring it. It also provides configurable queue retry/DLQ/metrics settings, native Python update middleware, and automatic TLS certificate/CA reload.

## Shortest-syntax inventory

The parser accepts the canonical direct forms: `/route value...`, `text "reply"`, direct event names such as `callback_query` and `inline_query`, payload filters such as `callback_query:approve`, typed media after `|`, compact keyboard arrays, and bare modifiers. It rejects the removed `>`, `=>`, `route`, `handle`, `on`, `event:` prefixes, explicit method wrappers, named parameter assignments, malformed nesting, unknown routes/events, duplicate routes, reversed caption/media forms, and invalid required/type/collection values.

The live catalog currently validates 194 Telegram methods and 387 object definitions. All method-free routes are generated from that catalog at runtime; no checked-in API JSON snapshot is used.

## Verification status

Target verification completed: Python unit tests, source compilation, all raw Python-DSL examples parsed, CLI help, live schema fetch, and forbidden-file audit. A Rust bridge test command could not run because this sandbox lacks the external `protoc` executable; this is an environment blocker, not a Python implementation gap.
