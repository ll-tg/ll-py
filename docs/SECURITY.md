# Security and deployment

Run the bot as a dedicated unprivileged user with a private runtime directory. Supply `TELEGRAM_BOT_TOKEN` through the environment or a secret manager; do not commit it to TOML, shell history, or logs. Rotate webhook secrets and Telegram tokens when staff or infrastructure changes.

For production, terminate TLS and client authentication at a hardened reverse proxy whenever possible. If direct TLS is used, configure `certfile` and `keyfile`; set `require_client_cert = true` and provide `cafile` for mutual TLS. The built-in helper uses Python's `ssl` module and verifies client certificates only when explicitly enabled.

Restrict `/healthz`, `/readyz`, and `/metrics` to localhost or an authenticated monitoring network. Set a bounded `queue_capacity`, put spool and DLQ files on a filesystem with quotas, and monitor the documented `ll_py_*` counters and gauges, especially `webhook_rejected_total`, `queue_rejected_total`, `queue_durable`, `spool_bytes`, and `polling_ready`. DLQ records may contain update content and must receive the same access controls as logs.

Handlers should be idempotent because delivery is at-least-once. `Store` is the only application-state boundary; do not treat the operational spool as a database. Validate user-controlled content in handlers and avoid logging tokens, authorization headers, or full sensitive updates.

Webhook admission is bounded by request size and queue capacity. Long polling is single-process by design; run only one poller per bot token unless an external lease is implemented by the deployment.

The built-in HTTP parser caps aggregate request headers at 16 KiB and applies a short socket read timeout while parsing. That timeout is per socket read, not a strict absolute deadline for the entire header sequence; keep the listener behind a reverse proxy that enforces total header-read deadlines, request-body limits, and connection timeouts.
