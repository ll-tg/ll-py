"""Remote-schema-aware Telegram Bot API client and Python shorthand helpers."""

from __future__ import annotations

import json
import ipaddress
import math
import mimetypes
import os
import re
import ssl
import stat
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .schema_validation import normalize_aliases, validate_parameters

SCHEMA_URL = "https://raw.githubusercontent.com/ll-tg/api/main/api.min.json"
_SCHEMA_CACHE: dict[str, Any] | None = None
_SCHEMA_CACHE_UNTIL = 0.0
_SCHEMA_CACHE_LOCK = threading.Lock()
_SCHEMA_CACHE_SECONDS = 3600.0
_SCHEMA_MAX_BYTES = 16 * 1024 * 1024
_SCHEMA_MAX_ENTRIES = 20_000
_SCHEMA_MAX_FIELDS = 100_000
_TELEGRAM_RESPONSE_MAX_BYTES = 8 * 1024 * 1024


def _load_bundled_schema() -> dict[str, Any]:
    """Compatibility name for the remotely fetched, process-memory-only schema."""
    return fetch_schema()


class TelegramAPIError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        error_code: int | None = None,
        retry_after: int | None = None,
        description: str | None = None,
        migrate_to_chat_id: int | None = None,
    ):
        super().__init__(message)
        self.error_code, self.retry_after = error_code, retry_after
        self.description, self.migrate_to_chat_id = description, migrate_to_chat_id


def _validate_method_params(method: str, params: dict[str, Any]) -> None:
    """Reject documented Telegram parameter violations before doing I/O."""

    def integer(
        name: str, minimum: int | None = None, maximum: int | None = None
    ) -> None:
        value = params.get(name)
        if value is None:
            return
        if isinstance(value, bool):
            raise ValueError(f"Telegram parameter {name} must be an integer")
        try:
            number = int(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Telegram parameter {name} must be an integer") from exc
        if str(value).strip() != str(number):
            raise ValueError(f"Telegram parameter {name} must be an integer")
        if (minimum is not None and number < minimum) or (
            maximum is not None and number > maximum
        ):
            raise ValueError(f"Telegram parameter {name} is out of range")

    def text(name: str, minimum: int, maximum: int) -> None:
        value = params.get(name)
        if value is not None and (
            not isinstance(value, str) or not minimum <= len(value) <= maximum
        ):
            raise ValueError(
                f"Telegram parameter {name} must contain {minimum}..{maximum} characters"
            )

    def collection(name: str, minimum: int, maximum: int) -> None:
        value = params.get(name)
        if isinstance(value, (list, tuple)) and not minimum <= len(value) <= maximum:
            raise ValueError(
                f"Telegram parameter {name} must contain {minimum}..{maximum} items"
            )

    def chat_or_inline() -> None:
        has_inline = "inline_message_id" in params
        has_chat = "chat_id" in params
        has_message = "message_id" in params
        if has_inline and (has_chat or has_message):
            raise ValueError(
                "Telegram parameters inline_message_id and chat_id/message_id are mutually exclusive"
            )
        if not has_inline and not (
            has_chat
            and has_message
            and params.get("chat_id") not in (None, "")
            and params.get("message_id") not in (None, "")
        ):
            raise ValueError(
                f"Telegram method {method} requires either inline_message_id or chat_id with message_id"
            )

    if method == "getUpdates":
        integer("limit", 1, 100)
        integer("timeout", 0)
    elif method == "setWebhook":
        integer("max_connections", 1, 100)
        url = params.get("url")
        if url and (
            not isinstance(url, str)
            or urllib.parse.urlparse(url).scheme != "https"
            or not urllib.parse.urlparse(url).netloc
        ):
            raise ValueError("Telegram setWebhook url must be a valid HTTPS URL")
        ip = params.get("ip_address")
        if ip and (not isinstance(ip, str) or _valid_ip(ip) is False):
            raise ValueError(
                "Telegram setWebhook ip_address must be a valid IP address"
            )
        secret = params.get("secret_token")
        if secret is not None and (
            not isinstance(secret, str)
            or not 1 <= len(secret) <= 256
            or re.fullmatch(r"[A-Za-z0-9_-]+", secret) is None
        ):
            raise ValueError("Telegram setWebhook secret_token is invalid")
    elif method in {"sendMessage", "editMessageText"}:
        text("text", 1, 4096)
        if method == "editMessageText":
            chat_or_inline()
    elif method in {
        "sendPhoto",
        "sendAudio",
        "sendDocument",
        "sendVideo",
        "sendAnimation",
        "sendVoice",
        "editMessageCaption",
    }:
        text("caption", 0, 1024)
        if method == "editMessageCaption":
            chat_or_inline()
    elif method == "answerCallbackQuery":
        text("text", 0, 200)
        integer("cache_time", 0)
    elif method in {"sendLocation", "editMessageLiveLocation"}:
        for name, low, high in (
            ("latitude", -90, 90),
            ("longitude", -180, 180),
            ("horizontal_accuracy", 0, 1500),
            ("live_period", 60, 86400),
        ):
            value = params.get(name)
            if value is None:
                continue
            try:
                number = int(value) if name == "live_period" else float(value)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"Telegram parameter {name} must be numeric") from exc
            if not math.isfinite(number) or not low <= number <= high:
                raise ValueError(f"Telegram parameter {name} is out of range")
    elif method in {"sendMediaGroup", "answerInlineQuery", "sendPoll", "setMyCommands"}:
        name, minimum, maximum = {
            "sendMediaGroup": ("media", 2, 10),
            "answerInlineQuery": ("results", 0, 50),
            "sendPoll": ("options", 2, 10),
            "setMyCommands": ("commands", 1, 100),
        }[method]
        value = params.get(name)
        if isinstance(value, (list, tuple)) and not minimum <= len(value) <= maximum:
            raise ValueError(
                f"Telegram parameter {name} must contain {minimum}..{maximum} items"
            )
        if method == "sendPoll":
            text("question", 1, 300)
            text("explanation", 0, 200)
            integer("open_period", 5, 600)
        elif method == "sendMediaGroup":
            _validate_media_group(value)
        elif method == "answerInlineQuery":
            text("next_offset", 0, 64)
        elif method == "setMyCommands":
            _validate_commands(value)
    elif method == "sendVideoNote":
        integer("length", 1, 640)
    elif method == "setChatTitle":
        text("title", 1, 128)
    elif method == "setMyName":
        text("name", 0, 64)
    elif method == "setMyDescription":
        text("description", 0, 512)
    elif method == "setMyShortDescription":
        text("short_description", 0, 120)
    elif method == "setChatDescription":
        text("description", 0, 255)
    elif method == "sendDice":
        if "emoji" in params and params["emoji"] not in {
            "🎲",
            "🎯",
            "🏀",
            "⚽",
            "🎰",
            "🏈",
        }:
            raise ValueError("Telegram sendDice emoji is not supported")
    elif method == "sendChatAction":
        actions = {
            "typing",
            "upload_photo",
            "record_video",
            "upload_video",
            "record_voice",
            "upload_voice",
            "upload_document",
            "choose_sticker",
            "find_location",
            "record_video_note",
            "upload_video_note",
        }
        if "action" in params and params["action"] not in actions:
            raise ValueError("Telegram sendChatAction action is not supported")
    elif method in {"answerPreCheckoutQuery", "answerShippingQuery"}:
        if (
            str(params.get("ok", "")).lower() == "false"
            and not str(params.get("error_message", "")).strip()
        ):
            raise ValueError(
                f"Telegram {method} requires error_message when ok is false"
            )
    elif method == "editMessageReplyMarkup":
        chat_or_inline()

    for name, value in params.items():
        if isinstance(value, str) and value.strip().startswith("file("):
            _validate_file_reference(value, name)


def _valid_ip(value: str) -> bool:
    try:
        ipaddress.ip_address(value)
        return True
    except ValueError:
        return False


def _validate_media_group(items: Any) -> None:
    if not isinstance(items, (list, tuple)):
        return
    types = []
    for item in items:
        if not isinstance(item, dict) or not item.get("type"):
            raise ValueError("Telegram media group item type is required")
        types.append(item["type"])
    first = types[0] if types else ""
    if first in {"audio", "document"}:
        if any(kind != first for kind in types):
            raise ValueError(
                f"Telegram {first} media groups cannot contain mixed items"
            )
    elif any(kind not in {"photo", "video"} for kind in types):
        raise ValueError("Telegram media groups may combine only photo and video items")


def _validate_commands(items: Any) -> None:
    if not isinstance(items, (list, tuple)):
        return
    for item in items:
        if not isinstance(item, dict):
            raise ValueError("Telegram command entries must be objects")
        for name, minimum, maximum in (("command", 1, 32), ("description", 1, 256)):
            value = item.get(name, "")
            if not isinstance(value, str) or not minimum <= len(value) <= maximum:
                raise ValueError(
                    f"Telegram command {name} must contain {minimum}..{maximum} characters"
                )


def _validate_multipart_sizes(
    method: str, files: dict[str, Path | tuple[str, bytes]]
) -> None:
    """Enforce Telegram's documented per-attachment multipart limits."""
    limit = 10 * 1024 * 1024 if method == "sendPhoto" else 50 * 1024 * 1024
    for name, upload in files.items():
        if isinstance(upload, tuple):
            size = len(upload[1])
        else:
            try:
                size = upload.stat().st_size
            except OSError as exc:
                raise ValueError(f"Telegram {method} attachment {name!r} is unreadable") from exc
        if size > limit:
            raise ValueError(
                f"Telegram {method} attachment {name!r} exceeds the {limit // (1024 * 1024)} MiB multipart limit"
            )


def _validate_file_reference(value: str, name: str) -> None:
    inner = value.strip()[5:-1].strip() if value.strip().endswith(")") else ""
    if len(inner) >= 2 and inner[0] == inner[-1] == '"':
        inner = inner[1:-1]
    if not inner or "\x00" in inner:
        raise ValueError(
            f"Telegram parameter {name}: file reference is empty or contains NUL"
        )
    if inner.startswith(("attach://", "file_id:")):
        return
    parsed = urllib.parse.urlparse(inner)
    if parsed.scheme in {"http", "https"} and parsed.netloc:
        return
    if Path(inner).is_absolute() and not Path(inner).exists():
        raise ValueError(f"Telegram parameter {name}: local file does not exist")


def _normalize_schema(raw: Any) -> dict[str, Any]:
    """Validate the current Telegram schema format and normalize fields for runtime consumers."""
    if not isinstance(raw, dict):
        raise ValueError("remote schema root must be an object")
    methods, types = raw.get("methods"), raw.get("types")
    if not isinstance(methods, dict) or not methods or not isinstance(types, dict):
        raise ValueError(
            "remote schema must contain non-empty methods and types objects"
        )
    version = raw.get("version")
    if not isinstance(version, str) or not version.strip():
        raise ValueError("remote schema is missing a non-empty version")
    if len(methods) > _SCHEMA_MAX_ENTRIES or len(types) > _SCHEMA_MAX_ENTRIES:
        raise ValueError("remote schema exceeds the supported catalog entry limit")
    normalized_methods: dict[str, Any] = {}
    field_count = 0
    for name, method in methods.items():
        if (
            not isinstance(name, str)
            or not isinstance(method, dict)
            or method.get("name", name) != name
        ):
            raise ValueError("remote schema contains a malformed method entry")
        fields = method.get("fields") or []
        if not isinstance(fields, list) or any(
            not isinstance(row, dict) or not isinstance(row.get("name"), str)
            for row in fields
        ):
            raise ValueError(f"remote schema method {name!r} has malformed fields")
        field_count += len(fields)
        if field_count > _SCHEMA_MAX_FIELDS:
            raise ValueError("remote schema exceeds the supported field limit")
        normalized_methods[name] = {"name": name, "parameters": fields}
    normalized_types: dict[str, Any] = {}
    for name, definition in types.items():
        if not isinstance(name, str) or not isinstance(definition, dict):
            raise ValueError("remote schema contains a malformed type entry")
        fields = definition.get("fields")
        if not isinstance(fields, list):
            continue  # Telegram enum/union entries are not field-bearing objects.
        if any(
            not isinstance(row, dict) or not isinstance(row.get("name"), str)
            for row in fields
        ):
            raise ValueError(f"remote schema type {name!r} has malformed fields")
        field_count += len(fields)
        if field_count > _SCHEMA_MAX_FIELDS:
            raise ValueError("remote schema exceeds the supported field limit")
        normalized_types[name] = {"fields": fields}
    return {
        "version": version,
        "source": raw.get("source"),
        "methods": normalized_methods,
        "objects": normalized_types,
    }


def fetch_schema(
    url: str = SCHEMA_URL, timeout: float = 15.0, *, refresh: bool = False
) -> dict[str, Any]:
    """Fetch and validate the Telegram API schema; cache only in memory for one hour.

    Explicit URLs bypass the shared cache, which also makes local HTTP fixtures useful
    in tests. Network/schema failures are surfaced and never replaced by stale data.
    """
    global _SCHEMA_CACHE, _SCHEMA_CACHE_UNTIL
    if (
        not url.startswith("https://")
        and not url.startswith("http://127.0.0.1")
        and not url.startswith("http://localhost")
    ):
        raise ValueError(
            "schema URL must use HTTPS (loopback HTTP is allowed for tests)"
        )
    use_cache = url == SCHEMA_URL
    with _SCHEMA_CACHE_LOCK:
        if (
            use_cache
            and not refresh
            and _SCHEMA_CACHE is not None
            and time.monotonic() < _SCHEMA_CACHE_UNTIL
        ):
            return _SCHEMA_CACHE
        req = urllib.request.Request(
            url, headers={"User-Agent": "ll-py/0.3"}
        )
        last_error: Exception | None = None
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=timeout) as response:
                    payload = response.read(_SCHEMA_MAX_BYTES + 1)
                    if len(payload) > _SCHEMA_MAX_BYTES:
                        raise ValueError(
                            "remote schema exceeds the 16 MiB response limit"
                        )
                    raw = json.loads(payload)
                schema = _normalize_schema(raw)
                if use_cache:
                    _SCHEMA_CACHE = schema
                    _SCHEMA_CACHE_UNTIL = time.monotonic() + _SCHEMA_CACHE_SECONDS
                return schema
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
                last_error = exc
                if attempt < 2:
                    time.sleep(0.15 * (attempt + 1))
            except ValueError:
                raise
        raise RuntimeError(
            f"failed to fetch valid Telegram API schema from {url}: {last_error}"
        ) from last_error


def inline_keyboard(*buttons: Any) -> dict[str, Any]:
    """Build one row from mappings, (label, callback) pairs, or ``"Label:callback"`` strings."""
    if not buttons:
        raise ValueError("an inline keyboard needs at least one button")
    row = []
    for button in buttons:
        if isinstance(button, dict):
            row.append(dict(button))
        elif isinstance(button, (tuple, list)) and len(button) == 2:
            row.append({"text": str(button[0]), "callback_data": str(button[1])})
        elif isinstance(button, str) and ":" in button:
            label, callback = button.split(":", 1)
            if not label or not callback:
                raise ValueError(
                    "compact buttons must have non-empty label and callback values"
                )
            row.append({"text": label, "callback_data": callback})
        else:
            raise ValueError(
                "buttons must be mappings, (label, callback) pairs, or Label:callback strings"
            )
    for button in row:
        callback = button.get("callback_data")
        if callback is not None and not 1 <= len(str(callback).encode("utf-8")) <= 64:
            raise ValueError("callback_data must contain 1..64 UTF-8 bytes")
    return {"inline_keyboard": [row]}


def poll_options(*options: str) -> list[str]:
    if (
        len(options) < 2
        or len(options) > 10
        or any(not isinstance(x, str) or not x for x in options)
    ):
        raise ValueError("poll requires 2–10 non-empty string options")
    return list(options)


def media_group(*items: Any) -> list[dict[str, Any]]:
    """Create Telegram InputMedia entries from (type, media[, caption]) tuples."""
    result = []
    for item in items:
        if isinstance(item, dict):
            entry = dict(item)
        elif isinstance(item, (tuple, list)) and len(item) in (2, 3):
            kind, media, *caption = item
            entry = {"type": kind, "media": media}
            if caption:
                entry["caption"] = caption[0]
        else:
            raise ValueError(
                "media entries must be mappings or (type, media[, caption]) tuples"
            )
        if (
            entry.get("type") not in {"photo", "video", "audio", "document"}
            or "media" not in entry
        ):
            raise ValueError("media group entries need a supported type and media")
        result.append(entry)
    if not 2 <= len(result) <= 10:
        raise ValueError("Telegram media groups require 2–10 entries")
    return result


# Required positional fields for frequently used methods, following Telegram's
# semantic order rather than relying on incidental generated optional fields.
_POSITIONAL = {
    "sendMessage": ("chat_id", "text"),
    "sendPhoto": ("chat_id", "photo"),
    "sendDocument": ("chat_id", "document"),
    "sendVideo": ("chat_id", "video"),
    "sendAudio": ("chat_id", "audio"),
    "sendAnimation": ("chat_id", "animation"),
    "sendVoice": ("chat_id", "voice"),
    "sendLocation": ("chat_id", "latitude", "longitude"),
    "sendPoll": ("chat_id", "question", "options"),
    "sendMediaGroup": ("chat_id", "media"),
    "editMessageText": ("text", "chat_id", "message_id"),
    "forwardMessage": ("chat_id", "from_chat_id", "message_id"),
    "copyMessage": ("chat_id", "from_chat_id", "message_id"),
    "banChatMember": ("chat_id", "user_id"),
    "getChatMemberCount": ("chat_id",),
    "setWebhook": ("url",),
    "deleteWebhook": (),
    "getUpdates": (),
}

_CANONICAL_ROUTES = {
    "sendMessage": "send",
    "sendPhoto": "photo",
    "sendDocument": "document",
    "sendVideo": "video",
    "sendAudio": "audio",
    "sendAnimation": "animation",
    "sendVoice": "voice",
    "sendLocation": "location",
    "sendPoll": "poll",
    "sendMediaGroup": "album",
    "editMessageText": "edit",
    "getUpdates": "updates",
    "forwardMessage": "forward",
    "copyMessage": "copy",
    "setWebhook": "webhook",
    "deleteWebhook": "off",
    "banChatMember": "ban",
    "getChatMemberCount": "count",
    "answerCallbackQuery": "callback_query",
    "answerInlineQuery": "inline_query",
}


def _kebab_method(method: str) -> str:
    return re.sub(r"([a-z0-9])([A-Z])", r"\1-\2", method).lower()


def _route_map(methods: set[str]) -> dict[str, str]:
    """Derive the schema's unique short route for each API method."""
    methods = set(methods) | set(_CANONICAL_ROUTES)
    preferred = {
        "sendMessage": "send",
        "sendPhoto": "photo",
        "sendDocument": "document",
        "sendLocation": "location",
        "sendPoll": "poll",
        "editMessageText": "edit",
        "sendMediaGroup": "album",
        "forwardMessage": "forward",
        "copyMessage": "copy",
        "getUpdates": "updates",
        "setWebhook": "webhook",
        "deleteWebhook": "off",
        "banChatMember": "ban",
        "getChatMemberCount": "count",
    }
    verbs = (
        "add",
        "answer",
        "approve",
        "ban",
        "close",
        "convert",
        "copy",
        "create",
        "decline",
        "delete",
        "edit",
        "export",
        "forward",
        "get",
        "gift",
        "hide",
        "leave",
        "log",
        "open",
        "pin",
        "post",
        "promote",
        "read",
        "refund",
        "remove",
        "reopen",
        "replace",
        "repost",
        "restrict",
        "revoke",
        "save",
        "send",
        "set",
        "stop",
        "transfer",
        "unban",
        "unhide",
        "unpin",
        "upgrade",
        "upload",
        "verify",
    )
    candidates: list[tuple[str, str, bool, str]] = []
    for method in methods:
        if method in {"answerCallbackQuery", "answerInlineQuery"}:
            continue
        route = preferred.get(method)
        if route is None:
            full = _kebab_method(method)
            route = None
            for verb in verbs:
                if (
                    method.startswith(verb)
                    and len(method) > len(verb)
                    and method[len(verb)].isupper()
                ):
                    route = _kebab_method(method[len(verb) :])
                    break
            candidates.append((method, route or full, False, full))
        else:
            candidates.append((method, route, True, _kebab_method(method)))
    counts: dict[str, int] = {}
    for _, route, _, _ in candidates:
        counts[route] = counts.get(route, 0) + 1
    result = {}
    for method, route, is_preferred, full in candidates:
        result[route if is_preferred or counts[route] == 1 else full] = method
    # Native API helper aliases; DSL source uses the direct event response forms.
    result.setdefault("callback-query", "answerCallbackQuery")
    result.setdefault("inline-query", "answerInlineQuery")
    return result


@dataclass(slots=True)
class TelegramClient:
    token: str
    api_base: str = "https://api.telegram.org"
    timeout: float = 30.0
    schema: dict[str, Any] | None = field(default_factory=_load_bundled_schema)
    allow_unknown_parameters: bool = False
    tls_context: ssl.SSLContext | None = None
    file_root: str | None = None
    rate_limit_per_second: float = 30.0
    retry_attempts: int = 0
    retry_base: float = 0.5
    on_call: Callable[[str, Exception | None, float], None] | None = None
    _rate_lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False
    )
    _last_request_at: float = field(default=0.0, init=False, repr=False)
    _checked_update_mode: str | None = field(default=None, init=False, repr=False)
    _update_mode_lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False
    )

    def __post_init__(self) -> None:
        if self.schema is None:
            self.schema = _load_bundled_schema()

    def _wait_for_rate_limit(self) -> None:
        """Serialize API starts at the configured global requests-per-second rate."""
        rate = float(self.rate_limit_per_second)
        if rate < 0 or not math.isfinite(rate):
            raise ValueError(
                "rate_limit_per_second must be a finite non-negative number"
            )
        if rate == 0:
            return
        interval = 1.0 / rate
        with self._rate_lock:
            now = time.monotonic()
            delay = (
                interval - (now - self._last_request_at)
                if self._last_request_at
                else 0.0
            )
            if delay > 0:
                time.sleep(delay)
            self._last_request_at = time.monotonic()

    def _method_names(self) -> set[str]:
        if not self.schema:
            return set()
        methods = self.schema.get("methods", {})
        return (
            set(methods)
            if isinstance(methods, dict)
            else {x.get("name") for x in methods if isinstance(x, dict)}
        )

    @staticmethod
    def canonical_method(method: str) -> str:
        method = {
            "poll": "getUpdates",
            "webhook": "setWebhook",
            "unwebhook": "deleteWebhook",
            "kickChatMember": "banChatMember",
            "getChatMembersCount": "getChatMemberCount",
        }.get(method, method)
        if "_" not in method:
            return method
        return re.sub(r"_([a-zA-Z0-9])", lambda match: match.group(1).upper(), method)

    def _definition(self, method: str) -> dict[str, Any] | None:
        methods = (self.schema or {}).get("methods", {})
        if isinstance(methods, dict):
            value = methods.get(method)
            return value if isinstance(value, dict) else None
        return next(
            (x for x in methods if isinstance(x, dict) and x.get("name") == method),
            None,
        )

    def method_for_route(self, route: str) -> str:
        """Resolve a canonical method-free route using aliases and schema uniqueness."""
        name = route.strip().removeprefix("/").replace("_", "-")
        if name in {"callback-query", "inline-query"}:
            return {
                "callback-query": "answerCallbackQuery",
                "inline-query": "answerInlineQuery",
            }[name]
        names = self._method_names()
        routes = _route_map(names)
        method = routes.get(name)
        if method is None:
            method = next((item for item in names if _kebab_method(item) == name), None)
        if method is None:
            raise ValueError(f"unknown canonical API route: /{name}")
        return method

    def positional_fields(
        self, method: str, *, schema_order: bool = False
    ) -> tuple[str, ...]:
        """Return a convenience profile, or the declared schema order on request."""
        method = self.canonical_method(method)
        profile = _POSITIONAL.get(method)
        if profile and not schema_order:
            return profile
        definition = self._definition(method)
        if definition:
            fields = definition.get("parameters", definition.get("params", []))
            if isinstance(fields, dict):
                return tuple(str(name) for name in fields)
            if isinstance(fields, list):
                return tuple(
                    str(item["name"])
                    for item in fields
                    if isinstance(item, dict) and isinstance(item.get("name"), str)
                )
        raise TypeError(
            f"no positional profile for {method}; provide a generated schema or use named parameters"
        )

    def call(self, method: str, **params: Any) -> Any:
        return self._request(method, params, http_method="POST")

    def call_get(self, method: str, **params: Any) -> Any:
        """Call a Telegram method using query parameters over HTTP GET."""
        return self._request(method, params, http_method="GET")

    def call_form(self, method: str, **params: Any) -> Any:
        """Call a Telegram method using application/x-www-form-urlencoded POST."""
        return self._request(method, params, http_method="POST")

    def call_envelope(self, method: str, **params: Any) -> dict[str, Any]:
        """Return Telegram's decoded success envelope instead of only `result`."""
        return self._request(method, params, http_method="POST", return_envelope=True)

    def call_get_envelope(self, method: str, **params: Any) -> dict[str, Any]:
        """GET variant of :meth:`call_envelope`."""
        return self._request(method, params, http_method="GET", return_envelope=True)

    def call_checked(self, method: str, **params: Any) -> Any:
        """Schema-validate and call; `call` also validates when a schema is loaded."""
        if self.schema is None:
            raise ValueError("schema-checked calls require a Telegram API schema")
        return self._checked_call(method, lambda: self.call(method, **params))

    def call_get_checked(self, method: str, **params: Any) -> Any:
        if self.schema is None:
            raise ValueError("schema-checked calls require a Telegram API schema")
        return self._checked_call(method, lambda: self.call_get(method, **params))

    def call_form_checked(self, method: str, **params: Any) -> Any:
        if self.schema is None:
            raise ValueError("schema-checked calls require a Telegram API schema")
        return self._checked_call(method, lambda: self.call_form(method, **params))

    def call_envelope_checked(self, method: str, **params: Any) -> dict[str, Any]:
        if self.schema is None:
            raise ValueError("schema-checked calls require a Telegram API schema")
        return self._checked_call(
            method, lambda: self.call_envelope(method, **params)
        )

    def call_get_envelope_checked(self, method: str, **params: Any) -> dict[str, Any]:
        if self.schema is None:
            raise ValueError("schema-checked calls require a Telegram API schema")
        return self._checked_call(
            method, lambda: self.call_get_envelope(method, **params)
        )

    def call_json(self, method: str, payload: dict[str, Any]) -> Any:
        """Call a Telegram method with an application/json object body."""
        if not isinstance(payload, dict):
            raise ValueError("Telegram JSON payload must be an object")
        method, params = self._validated_params(method, payload)
        try:
            body = json.dumps(params, separators=(",", ":")).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValueError("Telegram JSON payload is not serializable") from exc
        request = urllib.request.Request(
            f"{self.api_base.rstrip('/')}/bot{self.token}/{method}",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        return self._send_request(method, request)

    def call_json_checked(self, method: str, payload: dict[str, Any]) -> Any:
        if self.schema is None:
            raise ValueError("schema-checked calls require a Telegram API schema")
        return self._checked_call(method, lambda: self.call_json(method, payload))

    def call_multipart(
        self,
        method: str,
        params: dict[str, Any],
        files: dict[str, bytes | tuple[str, bytes]],
    ) -> Any:
        """Call using in-memory file parts; file values may include a filename."""
        if not isinstance(params, dict) or not isinstance(files, dict):
            raise ValueError("multipart parameters and files must be objects")
        method, params = self._validated_params(method, params)
        normalized_files: dict[str, tuple[str, bytes]] = {}
        for name, upload in files.items():
            if not isinstance(name, str) or not name:
                raise ValueError("multipart file field names must be non-empty strings")
            if isinstance(upload, bytes):
                normalized_files[name] = (name, upload)
            elif (
                isinstance(upload, tuple)
                and len(upload) == 2
                and isinstance(upload[0], str)
                and upload[0]
                and isinstance(upload[1], bytes)
            ):
                normalized_files[name] = upload
            else:
                raise ValueError("multipart files must be bytes or (filename, bytes) pairs")
        _validate_multipart_sizes(method, normalized_files)
        values = {
            key: self._encode(value)
            for key, value in params.items()
            if value is not None
        }
        body, content_type = self._multipart(values, normalized_files)
        request = urllib.request.Request(
            f"{self.api_base.rstrip('/')}/bot{self.token}/{method}",
            data=body,
            headers={"Content-Type": content_type},
            method="POST",
        )
        return self._send_request(method, request)

    def call_multipart_checked(
        self,
        method: str,
        params: dict[str, Any],
        files: dict[str, bytes | tuple[str, bytes]],
    ) -> Any:
        if self.schema is None:
            raise ValueError("schema-checked calls require a Telegram API schema")
        return self._checked_call(
            method, lambda: self.call_multipart(method, params, files)
        )

    def reset_update_mode(self) -> None:
        """Forget checked polling/webhook state after an externally managed change."""
        with self._update_mode_lock:
            self._checked_update_mode = None

    def _checked_call(self, method: str, operation: Callable[[], Any]) -> Any:
        canonical = self.canonical_method(method)
        with self._update_mode_lock:
            if canonical == "getUpdates" and self._checked_update_mode == "webhook":
                raise ValueError("getUpdates cannot be used while webhook mode is active")
            if canonical == "setWebhook" and self._checked_update_mode == "polling":
                raise ValueError("setWebhook cannot be used while polling mode is active")
            result = operation()
            if canonical == "getUpdates":
                self._checked_update_mode = "polling"
            elif canonical == "setWebhook":
                self._checked_update_mode = "webhook"
            elif canonical == "deleteWebhook":
                self._checked_update_mode = None
            return result

    def _validated_params(
        self, method: str, params: dict[str, Any]
    ) -> tuple[str, dict[str, Any]]:
        method = self.canonical_method(method)
        _validate_method_params(method, params)
        if self.schema is not None and method not in self._method_names():
            raise ValueError(f"unknown Telegram method: {method}")
        if self.schema is not None:
            params = validate_parameters(
                method,
                params,
                self.schema,
                allow_unknown_parameters=self.allow_unknown_parameters,
            )
        return method, normalize_aliases(params)

    def _send_request(
        self, method: str, request: urllib.request.Request, *, return_envelope=False
    ) -> Any:
        started = time.monotonic()
        error = None
        try:
            return self._perform_request(method, request, return_envelope=return_envelope)
        except BaseException as exc:
            error = exc
            raise
        finally:
            callback = self.on_call
            if callback is not None:
                try:
                    callback(method, error, max(0.0, time.monotonic() - started))
                except Exception:
                    pass

    def _perform_request(
        self, method: str, request: urllib.request.Request, *, return_envelope=False
    ) -> Any:
        if (
            isinstance(self.retry_attempts, bool)
            or not isinstance(self.retry_attempts, int)
            or self.retry_attempts < 0
        ):
            raise ValueError("retry_attempts must be a non-negative integer")
        if not math.isfinite(self.retry_base) or self.retry_base < 0:
            raise ValueError("retry_base must be a finite non-negative number")
        kwargs = {"timeout": self.timeout}
        if self.tls_context is not None:
            kwargs["context"] = self.tls_context
        try:
            self._wait_for_rate_limit()
            with urllib.request.urlopen(request, **kwargs) as response:
                raw_response = response.read(_TELEGRAM_RESPONSE_MAX_BYTES + 1)
                if len(raw_response) > _TELEGRAM_RESPONSE_MAX_BYTES:
                    raise TelegramAPIError(
                        "Telegram response exceeds the 8 MiB response limit"
                    )
                payload = json.loads(raw_response)
        except urllib.error.HTTPError as exc:
            try:
                error_body = exc.read(_TELEGRAM_RESPONSE_MAX_BYTES + 1)
                error_payload = (
                    json.loads(error_body)
                    if len(error_body) <= _TELEGRAM_RESPONSE_MAX_BYTES
                    else {}
                )
            except (ValueError, OSError):
                error_payload = {}
            parameters = error_payload.get("parameters") or {}
            raise TelegramAPIError(
                error_payload.get("description", f"Telegram HTTP error {exc.code}"),
                error_code=exc.code,
                retry_after=parameters.get("retry_after"),
                description=error_payload.get("description"),
                migrate_to_chat_id=parameters.get("migrate_to_chat_id"),
            ) from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            message = str(exc).replace(self.token, "[REDACTED]")
            raise TelegramAPIError(f"Telegram transport error: {message}") from exc
        if not payload.get("ok"):
            parameters = payload.get("parameters") or {}
            raise TelegramAPIError(
                payload.get("description", "Telegram request failed"),
                error_code=payload.get("error_code"),
                retry_after=parameters.get("retry_after"),
                description=payload.get("description"),
                migrate_to_chat_id=parameters.get("migrate_to_chat_id"),
            )
        return payload if return_envelope else payload.get("result")

    def _request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        http_method: str,
        return_envelope: bool = False,
    ) -> Any:
        method, params = self._validated_params(method, params)
        url = f"{self.api_base.rstrip('/')}/bot{self.token}/{method}"
        values: dict[str, Any] = {}
        files: dict[str, tuple[str, bytes]] = {}

        def nested(value: Any) -> Any:
            if isinstance(value, Path) or (
                isinstance(value, str) and self._is_local_file(value)
            ):
                field = f"file{len(files)}"
                files[field] = self._safe_upload_path(value)
                return f"attach://{field}"
            if isinstance(value, dict):
                return {key: nested(item) for key, item in value.items()}
            if isinstance(value, (list, tuple)):
                return [nested(item) for item in value]
            return value

        for key, value in params.items():
            if value is None:
                continue
            if isinstance(value, Path) or (
                isinstance(value, str) and self._is_local_file(value)
            ):
                files[key] = self._safe_upload_path(value)
                values[key] = f"attach://{key}"
            elif isinstance(value, (dict, list, tuple)):
                values[key] = json.dumps(nested(value), separators=(",", ":"))
            else:
                values[key] = self._encode(value)
        if files:
            _validate_multipart_sizes(method, files)
            body, content_type = self._multipart(values, files)
        else:
            body = urllib.parse.urlencode(values).encode()
            content_type = "application/x-www-form-urlencoded"
        headers = {"Content-Type": content_type} if content_type else {}
        if http_method == "GET":
            if files:
                raise ValueError("GET requests cannot upload local files")
            url += "?" + urllib.parse.urlencode(values)
            request = urllib.request.Request(url, headers=headers, method="GET")
        else:
            request = urllib.request.Request(url, data=body, headers=headers, method="POST")
        return self._send_request(method, request, return_envelope=return_envelope)

    @staticmethod
    def _encode(value: Any) -> Any:
        if isinstance(value, bool):
            return str(value).lower()
        if isinstance(value, (dict, list, tuple)):
            return json.dumps(value, separators=(",", ":"))
        return value

    def _is_local_file(self, value: str) -> bool:
        if value.startswith(("http://", "https://", "attach://")):
            return False
        try:
            candidate = Path(value)
            return (
                candidate.is_absolute()
                or ".." in candidate.parts
                or candidate.is_file()
                or bool(self.file_root and (Path(self.file_root) / candidate).is_file())
            )
        except OSError:
            return False

    def _safe_upload_path(self, value: str | Path) -> tuple[str, bytes]:
        if self.file_root is None:
            raise ValueError("local uploads require a configured file_root")
        supplied = Path(value)
        if supplied.is_absolute() or ".." in supplied.parts:
            raise ValueError(
                "upload path is outside configured file_root or uses directory traversal"
            )
        parts = tuple(part for part in supplied.parts if part not in ("", "."))
        if not parts:
            raise ValueError("upload path must name a file beneath configured file_root")
        if not hasattr(os, "O_NOFOLLOW") or os.open not in getattr(os, "supports_dir_fd", set()):
            raise ValueError("secure local uploads require dir_fd and O_NOFOLLOW support")
        root = Path(self.file_root).resolve()
        directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0)
        nofollow = os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
        opened_dirs: list[int] = []
        root_fd = os.open(root, directory_flags)
        opened_dirs.append(root_fd)
        try:
            parent_fd = root_fd
            for component in parts[:-1]:
                parent_fd = os.open(
                    component, directory_flags | os.O_NOFOLLOW, dir_fd=parent_fd
                )
                opened_dirs.append(parent_fd)
            file_fd = os.open(parts[-1], os.O_RDONLY | nofollow, dir_fd=parent_fd)
            try:
                info = os.fstat(file_fd)
                if not stat.S_ISREG(info.st_mode):
                    raise ValueError("upload is not a regular file")
                limit = 50 * 1024 * 1024
                if info.st_size > limit:
                    raise ValueError("upload exceeds the 50 MiB limit")
                chunks = bytearray()
                while len(chunks) <= limit:
                    block = os.read(file_fd, min(1024 * 1024, limit + 1 - len(chunks)))
                    if not block:
                        break
                    chunks.extend(block)
                if len(chunks) > limit:
                    raise ValueError("upload exceeds the 50 MiB limit")
                return parts[-1], bytes(chunks)
            finally:
                os.close(file_fd)
        except OSError as exc:
            raise ValueError("upload path is unreadable, non-regular, or crosses a symlink") from exc
        finally:
            for directory_fd in reversed(opened_dirs):
                os.close(directory_fd)

    @staticmethod
    def _multipart(
        values: dict[str, Any], files: dict[str, Path | tuple[str, bytes]]
    ) -> tuple[bytes, str]:
        boundary = "lazygram-" + uuid.uuid4().hex
        chunks = []
        for key, value in values.items():
            if any(char in key for char in '\r\n"\\'):
                raise ValueError(
                    "multipart parameter names cannot contain header control characters"
                )
            chunks += [
                f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'.encode()
            ]
        for key, upload in files.items():
            if any(char in key for char in '\r\n"\\'):
                raise ValueError(
                    "multipart parameter names cannot contain header control characters"
                )
            if isinstance(upload, tuple):
                upload_name, upload_bytes = upload
            else:
                upload_name, upload_bytes = upload.name, upload.read_bytes()
            mime = mimetypes.guess_type(upload_name)[0] or "application/octet-stream"
            filename = (
                upload_name.replace("\\", "_")
                .replace('"', "_")
                .replace("\r", "_")
                .replace("\n", "_")
            )
            chunks += [
                f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"; filename="{filename}"\r\nContent-Type: {mime}\r\n\r\n'.encode(),
                upload_bytes,
                b"\r\n",
            ]
        chunks.append(f"--{boundary}--\r\n".encode())
        return b"".join(chunks), f"multipart/form-data; boundary={boundary}"

    def invoke(self, method: str, *args: Any, **params: Any) -> Any:
        """Invoke using common method-specific short positional orders and modifiers."""
        method = self.canonical_method(method)
        definition = self._definition(method) or {}
        declared = definition.get(
            "parameters", definition.get("params", definition.get("fields", []))
        )
        if isinstance(declared, dict):
            declared_names = set(declared)
        elif isinstance(declared, list):
            declared_names = {
                item.get("name")
                for item in declared
                if isinstance(item, dict) and isinstance(item.get("name"), str)
            }
        else:
            declared_names = set()
        parse_mode_parameter = next(
            (
                name
                for name in ("parse_mode", "question_parse_mode")
                if name in declared_names
            ),
            "parse_mode",
        )
        modifiers = {
            "HTML": (parse_mode_parameter, "HTML"),
            "MARKDOWN": (parse_mode_parameter, "Markdown"),
            "MARKDOWNV2": (parse_mode_parameter, "MarkdownV2"),
            "MUTE": ("disable_notification", True),
            "SILENT": ("disable_notification", True),
            "QUIET": ("disable_notification", True),
            "UNMUTE": ("disable_notification", False),
            "NOTIFY": ("disable_notification", False),
        }
        positional = [
            x for x in args if not (isinstance(x, str) and x.upper() in modifiers)
        ]
        for arg in args:
            if isinstance(arg, str) and arg.upper() in modifiers:
                key, value = modifiers[arg.upper()]
                if key not in params:
                    params[key] = value
        try:
            fields = self.positional_fields(method)
        except TypeError:
            if args:
                raise
            fields = ()
        if (
            method in (
                "sendPhoto", "sendDocument", "sendVideo", "sendAudio",
                "sendAnimation", "sendVoice",
            )
            and len(positional) >= 2
        ):
            media_start = 1 if len(positional) >= 3 else 0
            a, b = positional[media_start : media_start + 2]

            def media_reference(value: Any) -> bool:
                return isinstance(value, (str, Path)) and (
                    isinstance(value, Path)
                    or str(value).startswith(("http://", "https://", "attach://"))
                    or Path(value).is_file()
                    or "/" in str(value)
                    or "\\" in str(value)
                )

            if media_reference(b) and not media_reference(a):
                positional[media_start : media_start + 2] = [b, a]
            if len(positional) == 3 and "caption" not in params:
                params["caption"] = positional.pop(2)
        if (
            method == "editMessageText"
            and len(positional) == 3
            and str(positional[1]).lstrip("-").isdigit()
            and str(positional[2]).lstrip("-").isdigit()
            and abs(int(positional[1])) < abs(int(positional[2]))
        ):
            positional[1], positional[2] = positional[2], positional[1]
        if len(positional) > len(fields):
            raise TypeError(f"too many positional arguments for {method}")
        for key, value in zip(fields, positional):
            if key in params:
                raise TypeError(f"{key} supplied both positionally and by name")
            params[key] = value
        return self.call(method, **params)

    def __getattr__(self, method: str):
        if method.startswith("_"):
            raise AttributeError(method)
        return lambda **params: self.call(method, **params)
