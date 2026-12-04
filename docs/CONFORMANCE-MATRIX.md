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

## Verified remaining gaps

Implementation limits include the following: the process-local interval scheduler starts and stops with the Bot runtime but does not provide persisted schedule configuration, service management, or cluster-coordinated scheduling. Lua policy hooks, dynamic cluster-member discovery/heartbeat, automatic inbox transfer after member failure, worker-process supervision, automatic `requires` package provisioning, and wrappers for every Telegram inline-keyboard button variant are not provided. Shared queues can be configured through `[cluster]` with a static member list and shared directory or supplied programmatically; they still require a filesystem that honors cross-process `flock` and durable append, only one consumer may be active per node ID, and delivery is at-least-once. Python application code can use third-party packages through normal Python imports after the operator explicitly installs them; `requirements.txt` and `examples/requests_bot.py` demonstrate that path. ACL checks gate inbound `telegram.receive` admission, but ACL rules are not persisted/configured through the CLI. The API client implements GET/query, URL-encoded POST, JSON POST, byte-backed multipart, schema-checked calls, per-client pacing, Telegram error metadata, method-specific multipart attachment limits, optional decoded response envelopes, and an 8 MiB response-body cap. Rooted local uploads are bounded to 50 MiB overall and additionally obey Telegram's 10 MiB photo and 50 MiB other-method limits. Descriptor-anchored upload opening prevents symlink/path replacement between validation and read on platforms supporting `dir_fd` and `O_NOFOLLOW`; other platforms reject local uploads rather than falling back to a racy path open. The launcher accepts both reference-style `[telegram]`/`[security]`/`[runtime]` configuration and legacy ll-py keys; it defaults to webhook mode when unspecified. Lua policy execution, application source hot reload, automatic cluster failover, systemd install/rolling-deploy/TLS-renewal helpers, persisted schedule configuration, and runtime CLI overrides remain intentionally outside the Python port's implemented scope. The runtime also provides renewable fenced file leases, polling lease heartbeats, configurable queue retry/DLQ/metrics settings, native Python update middleware, and automatic TLS certificate/CA reload.

## Shortest-syntax inventory

The parser accepts the canonical direct forms: `/route value...`, `text "reply"`, direct event names such as `callback_query` and `inline_query`, payload filters such as `callback_query:approve`, typed media after `|`, compact keyboard arrays, and bare modifiers. It rejects the removed `>`, `=>`, `route`, `handle`, `on`, `event:` prefixes, explicit method wrappers, named parameter assignments, malformed nesting, unknown routes/events, duplicate routes, reversed caption/media forms, and invalid required/type/collection values.

The live catalog currently validates 194 Telegram methods and 387 object definitions. All method-free routes are generated from that catalog at runtime; no checked-in API JSON snapshot is used.

## Verification status

Target verification completed: Python unit tests, source compilation, all raw Python-DSL examples parsed, CLI help, live schema fetch, and forbidden-file audit. A Rust bridge test command could not run because this sandbox lacks the external `protoc` executable; this is an environment blocker, not a Python implementation gap.
