from __future__ import annotations

import argparse
import os
import sys
import tomllib
from pathlib import Path
from typing import Any


def _runtime_options(config: dict[str, Any]) -> dict[str, Any]:
    listen = config.get("listen", "127.0.0.1:8080")
    host, port = listen.rsplit(":", 1)
    telegram = config.get("telegram", {})
    security = config.get("security", {})
    tls_config = config.get("tls", {}) or security
    tls = tls_config if tls_config.get("enabled", False) else None
    return {
        "mode": telegram.get("mode")
        or config.get("mode")
        or os.environ.get("LL_PY_MODE")
        or os.environ.get("LAZYGRAM_MODE", "webhook"),
        "host": host,
        "port": int(port),
        "webhook_path": telegram.get(
            "webhook_path", config.get("webhook_path", "/telegram/webhook")
        ),
        "tls": tls,
    }


def _bot_from_config(
    config: dict[str, Any],
    *,
    file_root: str | None = None,
    schema: dict[str, Any] | None = None,
):
    """Construct a bot using the shared TOML-to-runtime configuration mapping."""
    from .bot import Bot

    telegram = config.get("telegram", {})
    security = config.get("security", {})
    runtime = config.get("runtime", {})
    token = (
        config.get("_cli_token")
        or os.environ.get("TELEGRAM_BOT_TOKEN")
        or telegram.get("token")
    )
    if not token:
        raise ValueError("set telegram.token or TELEGRAM_BOT_TOKEN")
    return Bot.from_token(
        token,
        api_base=telegram.get("api_base", "https://api.telegram.org"),
        api_timeout=telegram.get("api_timeout", 30.0),
        rate_limit_per_second=telegram.get("rate_limit_per_second", 30.0),
        api_retry_attempts=telegram.get("api_retry_attempts", 2),
        api_retry_base=telegram.get("api_retry_base", 0.5),
        file_root=telegram.get("file_root") or file_root,
        schema=schema,
        polling_timeout=telegram.get(
            "polling_timeout_seconds", telegram.get("polling_timeout", 25)
        ),
        polling_limit=telegram.get("polling_limit", 100),
        polling_offset_path=telegram.get("polling_offset_path"),
        workers=config.get("workers", 9),
        queue_capacity=config.get("queue_capacity", 1024),
        spool_path=config.get("queue_spool_path", config.get("spool_path")),
        dead_letter_path=runtime.get(
            "dead_letter_path", config.get("dead_letter_path")
        ),
        dead_letter_max_bytes=runtime.get(
            "dead_letter_max_bytes", config.get("dead_letter_max_bytes", 0)
        ),
        metrics_path=runtime.get("metrics_path", config.get("metrics_path", "/metrics")),
        retry_base_seconds=runtime.get(
            "retry_base_seconds", config.get("retry_base_seconds", 2.0)
        ),
        max_retries=runtime.get("max_retries", config.get("max_retries", 5)),
        webhook_secret=(
            config.get("_cli_secret")
            or os.environ.get("TELEGRAM_WEBHOOK_SECRET")
            or security.get("webhook_secret")
            or config.get("webhook_secret")
        ),
        shutdown_timeout=config.get("shutdown_timeout", 10.0),
        lease=_lease_from_config(config),
        shared_queue=_shared_queue_from_config(config),
        dedup_window_seconds=float(config.get("dedup_window_seconds", 600.0)),
    )


def _execute_entrypoint(
    path: str, argv: list[str], config: dict[str, Any] | None = None
) -> int:
    """Execute a bot file, then start its exported ``bot`` or ``build_bot(config)``."""
    entrypoint = Path(path)
    if not entrypoint.is_file():
        raise FileNotFoundError(f"entrypoint not found: {path}")

    source = entrypoint.read_text(encoding="utf-8")
    from .shortest import looks_like_source

    if looks_like_source(source):
        forwarded, grants = _shortest_args(argv)
        return _execute_shortest(
            entrypoint, source, dict(config or {}), forwarded, grants
        )
    code = compile(source, str(entrypoint), "exec")
    from .bot import Bot

    config = dict(config or {})
    entrypoint_config = {
        key: value for key, value in config.items()
        if key not in {"_cli_token", "_cli_secret"}
    }
    injected = {
        "__name__": "__main__",
        "__file__": str(entrypoint),
        "__package__": None,
        "Bot": Bot,
        "argparse": argparse,
        "config": entrypoint_config,
        "os": os,
        "tomllib": tomllib,
    }
    previous_argv = sys.argv
    sys.argv = [str(entrypoint), *argv]
    try:
        exec(code, injected, injected)
        bot = injected.get("bot")
        if bot is None:
            builder = injected.get("build_bot")
            if not callable(builder):
                raise ValueError(
                    "entrypoint must define a bot object or build_bot(config)"
                )
            bot = builder(config)
        run = getattr(bot, "run", None)
        if not callable(run):
            raise ValueError("entrypoint bot must provide a callable run() method")
        run(**_runtime_options(config))
    finally:
        sys.argv = previous_argv
    return 0


def _shortest_args(argv: list[str]) -> tuple[list[str], set[str]]:
    """Remove CLI-only options from DSL execution arguments."""
    remaining: list[str] = []
    grants: set[str] = set()
    index = 0
    while index < len(argv):
        arg = argv[index]
        if arg == "--config":
            if index + 1 >= len(argv):
                raise ValueError("--config requires a path")
            index += 2
            continue
        if arg.startswith("--config="):
            if not arg.partition("=")[2]:
                raise ValueError("--config requires a path")
            index += 1
            continue
        if arg == "--allow-block":
            if index + 1 >= len(argv) or not argv[index + 1]:
                raise ValueError("--allow-block requires language:name")
            grants.add(argv[index + 1])
            index += 2
            continue
        if arg.startswith("--allow-block="):
            value = arg.partition("=")[2]
            if not value:
                raise ValueError("--allow-block requires language:name")
            grants.add(value)
            index += 1
            continue
        remaining.append(arg)
        index += 1
    if remaining:
        raise ValueError(
            "raw DSL entrypoints do not accept positional script arguments"
        )
    return remaining, grants


def _execute_shortest(
    entrypoint: Path,
    source: str,
    config: dict[str, Any],
    argv: list[str],
    cli_grants: set[str],
) -> int:
    from .shortest import BUILTIN_SCHEMA, parse, register

    program = parse(source)
    security_config = config.get("security", {})
    security_grants = (
        security_config.get("allow_blocks", [])
        if isinstance(security_config, dict)
        else []
    )
    configured = config.get("allow_blocks", security_grants)
    if isinstance(configured, str):
        configured = [configured]
    grants = set(cli_grants) | {item for item in configured if isinstance(item, str)}
    bot = _bot_from_config(
        config,
        file_root=str(entrypoint.resolve().parent),
        schema=BUILTIN_SCHEMA,
    )
    register(bot, program, source_dir=entrypoint.resolve().parent, allow_blocks=grants)
    bot.run(**_runtime_options(config))
    return 0


def _load_config(config_path: str | None) -> dict[str, Any]:
    if not config_path:
        return {}
    with open(config_path, "rb") as fh:
        return tomllib.load(fh)


def _apply_runtime_overrides(
    config: dict[str, Any], *, listen: str | None = None,
    token: str | None = None, secret: str | None = None,
) -> dict[str, Any]:
    """Overlay Python-equivalent daemon flags without mutating loaded config."""
    result = dict(config)
    if listen is not None:
        if not listen or ":" not in listen:
            raise ValueError("--webhook/--listen requires HOST:PORT")
        host, port = listen.rsplit(":", 1)
        try:
            port_number = int(port)
        except ValueError as exc:
            raise ValueError("--webhook/--listen port must be an integer") from exc
        if not host or not 0 < port_number < 65536:
            raise ValueError("--webhook/--listen requires a valid host and port")
        result["listen"] = listen
    if token is not None:
        if not token:
            raise ValueError("--token must not be empty")
        telegram = dict(result.get("telegram", {}))
        telegram["token"] = token
        result["telegram"] = telegram
        result["_cli_token"] = token
    if secret is not None:
        if not secret:
            raise ValueError("--secret must not be empty")
        security = dict(result.get("security", {}))
        security["webhook_secret"] = secret
        result["security"] = security
        result["_cli_secret"] = secret
    return result


def _run_default(
    config_path: str | None, *, listen: str | None = None,
    token: str | None = None, secret: str | None = None,
) -> int:
    cfg = _apply_runtime_overrides(
        _load_config(config_path), listen=listen, token=token, secret=secret
    )
    tls = cfg.get("tls") if cfg.get("tls", {}).get("enabled", False) else None
    bot = _bot_from_config(cfg)
    from .examples import install_default_routes

    install_default_routes(bot)
    listen = cfg.get("listen", "127.0.0.1:8080")
    bot.run(
        mode=_runtime_options(cfg)["mode"],
        host=listen.rsplit(":", 1)[0],
        port=int(listen.rsplit(":", 1)[1]),
        webhook_path=_runtime_options(cfg)["webhook_path"],
        tls=tls,
    )
    return 0


def _lease_from_config(config: dict[str, Any]):
    cluster = config.get("cluster", {})
    if not isinstance(cluster, dict) or not cluster.get("lease_path"):
        return None
    from .coordination import LeaseCoordinator
    return LeaseCoordinator(cluster["lease_path"], cluster.get("node_id"), float(cluster.get("lease_ttl_seconds", 15.0)))


def _shared_queue_from_config(config: dict[str, Any]):
    cluster = config.get("cluster", {})
    if not isinstance(cluster, dict):
        return None
    members = cluster.get("members", [])
    queue_dir = cluster.get("queue_dir")
    if not queue_dir or not isinstance(members, (list, tuple)) or len(members) <= 1:
        return None
    node_id = cluster.get("node_id")
    if not node_id:
        raise ValueError("cluster.node_id is required when shared queue members are configured")
    from .queue import FileSharedQueueBackend, SharedQueueCoordinator

    return SharedQueueCoordinator(
        node_id,
        members,
        FileSharedQueueBackend(queue_dir),
    )


def _config_from_args(config_path: str | None, forwarded: list[str]) -> str | None:
    """Find --config before or after the entrypoint while preserving its argv."""
    if config_path:
        return config_path
    for index, arg in enumerate(forwarded):
        if arg == "--config":
            if index + 1 >= len(forwarded):
                raise ValueError("--config requires a path")
            return forwarded[index + 1]
        if arg.startswith("--config="):
            value = arg.partition("=")[2]
            if not value:
                raise ValueError("--config requires a path")
            return value
    return None


def main(argv=None):
    p = argparse.ArgumentParser(prog="lazygram")
    p.add_argument("--config")
    p.add_argument("--webhook", "--listen", dest="listen", metavar="HOST:PORT")
    p.add_argument("--token", help="override the Telegram bot token")
    p.add_argument("--secret", help="override the Telegram webhook secret")
    p.add_argument(
        "--allow-block",
        action="append",
        default=[],
        metavar="LANG:NAME",
        help="grant a native source block (repeat for multiple blocks)",
    )
    p.add_argument("target", nargs="?", default="run")
    p.add_argument("entrypoint_args", nargs=argparse.REMAINDER)
    args = p.parse_args(argv)
    if args.target == "api-schema-check":
        from .api import fetch_schema

        schema = fetch_schema()
        methods = schema.get("methods", {})
        print(f"remote schema valid: {schema.get('version')} ({len(methods)} methods)")
        return 0
    if args.target == "run":
        try:
            return _run_default(
                args.config, listen=args.listen, token=args.token, secret=args.secret
            )
        except (OSError, tomllib.TOMLDecodeError, ValueError) as exc:
            p.error(str(exc))

    forwarded = list(args.entrypoint_args)
    if args.config:
        forwarded = ["--config", args.config, *forwarded]
    try:
        config = _apply_runtime_overrides(
            _load_config(_config_from_args(args.config, forwarded)),
            listen=args.listen,
            token=args.token,
            secret=args.secret,
        )
        if args.allow_block:
            forwarded = [
                *forwarded,
                *(
                    item
                    for grant in args.allow_block
                    for item in ("--allow-block", grant)
                ),
            ]
        return _execute_entrypoint(args.target, forwarded, config)
    except (
        OSError,
        RuntimeError,
        SyntaxError,
        tomllib.TOMLDecodeError,
        ValueError,
    ) as exc:
        p.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
