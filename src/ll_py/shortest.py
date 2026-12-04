"""Parser and runner for the canonical lazygram shortest source syntax.

The current Telegram schema is fetched remotely and cached in process memory;
the source format does not depend on a bundled schema catalog.
"""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .bot import _EVENT_KEYS, _edit_target_parameters
from .api import _POSITIONAL
from .schema_validation import schema_parameters, value_matches

from .api import fetch_schema

BUILTIN_SCHEMA = fetch_schema()

_HOST_LANGUAGE = "py"
_MODIFIERS = {
    "html": ("parse_mode", "HTML"),
    "markdown": ("parse_mode", "Markdown"),
    "markdownv2": ("parse_mode", "MarkdownV2"),
    "mute": ("disable_notification", True),
    "silent": ("disable_notification", True),
    "quiet": ("disable_notification", True),
    "unmute": ("disable_notification", False),
    "notify": ("disable_notification", False),
    "pin": ("pin", True),
}
_PREFERRED_ROUTES = {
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
_ACTION_PREFIXES = (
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
_CONTEXT_PARAMETERS = {"chat_id"}


@dataclass(frozen=True, slots=True)
class Diagnostic:
    line: int
    message: str

    def __str__(self) -> str:
        return f"line {self.line}: {self.message}"


class ShortestSyntaxError(ValueError):
    def __init__(self, diagnostics: list[Diagnostic] | Diagnostic):
        if isinstance(diagnostics, Diagnostic):
            diagnostics = [diagnostics]
        self.diagnostics = diagnostics
        super().__init__("\n".join(str(item) for item in diagnostics))


@dataclass(frozen=True, slots=True)
class Route:
    pattern: str
    kind: str
    target: str
    values: tuple[Any, ...] = ()
    modifiers: tuple[str, ...] = ()
    line: int = 1


@dataclass(frozen=True, slots=True)
class Block:
    language: str
    name: str
    dependencies: tuple[str, ...]
    source: str
    line: int


@dataclass(frozen=True, slots=True)
class Program:
    routes: tuple[Route, ...]
    blocks: tuple[Block, ...]


def _kebab(method: str) -> str:
    out: list[str] = []
    prev_lower_or_digit = False
    for ch in method:
        if ch.isascii() and ch.isupper() and prev_lower_or_digit:
            out.append("-")
        out.append(ch.lower())
        prev_lower_or_digit = ch.isascii() and (ch.islower() or ch.isdigit())
    return "".join(out)


def _shortened(method: str, full: str) -> str:
    if "-" not in full:
        return full
    prefix, suffix = full.split("-", 1)
    if prefix in _ACTION_PREFIXES and suffix:
        original_prefix = "".join(ch for ch in method if ch.isascii() and ch.islower())
        if original_prefix:
            return suffix
    return full


def canonical_route_map(schema: dict[str, Any] | None = None) -> dict[str, str]:
    """Produce the same collision-aware method-free routes as lazygram."""
    methods = (schema or BUILTIN_SCHEMA).get("methods", {})
    names = (
        list(methods)
        if isinstance(methods, dict)
        else [
            row["name"]
            for row in methods
            if isinstance(row, dict) and isinstance(row.get("name"), str)
        ]
    )
    candidates: list[tuple[str, str, bool, str]] = []
    for method in names:
        if method in {"answerCallbackQuery", "answerInlineQuery"}:
            continue
        full = _kebab(method)
        preferred = _PREFERRED_ROUTES.get(method)
        candidate = preferred if preferred else _shortened(method, full)
        candidates.append((method, candidate, preferred is not None, full))
    counts: dict[str, int] = {}
    for _, candidate, _, _ in candidates:
        counts[candidate] = counts.get(candidate, 0) + 1
    return {
        (candidate if preferred or counts[candidate] == 1 else full): method
        for method, candidate, preferred, full in candidates
    }


def looks_like_source(source: str) -> bool:
    """Recognize raw DSL without stealing normal Python module entrypoints."""
    python_heads = {
        "import",
        "from",
        "def",
        "class",
        "async",
        "await",
        "return",
        "if",
        "elif",
        "else",
        "for",
        "while",
        "try",
        "except",
        "finally",
        "with",
        "pass",
        "global",
        "nonlocal",
        "raise",
        "del",
        "assert",
        "yield",
        "break",
        "continue",
        "lambda",
        "match",
        "case",
    }
    for raw in source.splitlines():
        line = raw.strip()
        if not line or line.startswith("//"):
            continue
        first = line.split(None, 1)[0]
        if (
            line.startswith(("/", "@"))
            or first == "text"
            or first.startswith("event:")
            or first in _EVENT_KEYS
            or first in {"route", "handle", "on"}
        ):
            return True
        # Unknown direct event names are still DSL-shaped when followed by a
        # quoted reply/payload action; ordinary Python statements are excluded.
        return (
            first not in python_heads
            and "=" not in line
            and re.match(r"^[A-Za-z_][A-Za-z0-9_-]*(?::[^\s]+)?\s+\"", line) is not None
        )
    return False


def _decode_quoted(raw: str, line: int) -> str:
    if len(raw) < 2 or raw[0] != '"':
        raise ShortestSyntaxError(Diagnostic(line, "expected a quoted string"))
    escaped = False
    end = None
    for i in range(1, len(raw)):
        ch = raw[i]
        if escaped:
            escaped = False
        elif ch == "\\":
            escaped = True
        elif ch == '"':
            end = i
            break
    if end is None:
        raise ShortestSyntaxError(Diagnostic(line, "unterminated quoted string"))
    body = raw[1:end]
    # JSON escapes are canonical; permit literal physical newlines too.
    body = body.replace("\r\n", "\\n").replace("\n", "\\n").replace("\r", "\\r")
    try:
        value = json.loads('"' + body + '"')
    except (json.JSONDecodeError, TypeError) as exc:
        raise ShortestSyntaxError(
            Diagnostic(line, f"malformed quoted string: {exc}")
        ) from exc
    if raw[end + 1 :].strip():
        raise ShortestSyntaxError(
            Diagnostic(line, "unexpected text after quoted string")
        )
    return value


def _scan_delimited(source: str, start: int, opener: str, closer: str) -> int:
    """Return the matching delimiter position, respecting strings and nesting."""
    depth = 0
    quote = False
    escaped = False
    for i in range(start, len(source)):
        ch = source[i]
        if quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = False
            continue
        if ch == '"':
            quote = True
        elif ch == opener:
            depth += 1
        elif ch == closer:
            depth -= 1
            if depth == 0:
                return i
    return -1


def _strip_comment(line: str) -> str:
    quote = False
    escaped = False
    for i, ch in enumerate(line):
        if quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = False
        elif ch == '"':
            quote = True
        elif line.startswith("//", i) and (i == 0 or line[i - 1].isspace()):
            return line[:i]
    return line


def _statements(source: str) -> list[tuple[str, int, int]]:
    """Yield top-level statements, retaining absolute offsets and line numbers."""
    result: list[tuple[str, int, int]] = []
    i, line, start_line = 0, 1, 1
    start = 0
    quote = False
    escaped = False
    stack: list[str] = []
    pairs = {"[": "]", "{": "}", "(": ")"}
    while i < len(source):
        ch = source[i]
        if quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = False
            if ch == "\n":
                line += 1
            i += 1
            continue
        if ch == '"':
            quote = True
        elif source.startswith("//", i):
            while i < len(source) and source[i] != "\n":
                i += 1
            continue
        elif ch in pairs:
            stack.append(pairs[ch])
        elif ch in "]})":
            if stack and stack[-1] == ch:
                stack.pop()
        elif ch == "\n":
            if not stack:
                statement = source[start:i].strip()
                if statement:
                    result.append((statement, start_line, start))
                start = i + 1
                start_line = line + 1
            line += 1
        i += 1
    tail = source[start:].strip()
    if tail:
        result.append((tail, start_line, start))
    if quote:
        raise ShortestSyntaxError(Diagnostic(start_line, "unterminated quoted string"))
    if stack:
        raise ShortestSyntaxError(
            Diagnostic(start_line, "unbalanced API/JSON delimiters")
        )
    return result


def _split_atoms(value: str, line: int) -> list[str]:
    atoms: list[str] = []
    start = 0
    quote = False
    escaped = False
    stack: list[str] = []
    pairs = {"[": "]", "{": "}", "(": ")"}
    for i, ch in enumerate(value):
        if quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = False
            continue
        if ch == '"':
            quote = True
        elif ch in pairs:
            stack.append(pairs[ch])
        elif ch in "]})":
            if not stack or stack.pop() != ch:
                raise ShortestSyntaxError(Diagnostic(line, "malformed nested value"))
        elif ch.isspace() and not stack:
            part = value[start:i].strip()
            if part:
                atoms.append(part)
            start = i + 1
    part = value[start:].strip()
    if part:
        atoms.append(part)
    if quote or stack:
        raise ShortestSyntaxError(
            Diagnostic(line, "unterminated string or nested value")
        )
    return atoms


def _split_commas(value: str, line: int) -> list[str]:
    items: list[str] = []
    start = 0
    quote = False
    escaped = False
    stack: list[str] = []
    pairs = {"[": "]", "{": "}", "(": ")"}
    for i, ch in enumerate(value):
        if quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = False
            continue
        if ch == '"':
            quote = True
        elif ch in pairs:
            stack.append(pairs[ch])
        elif ch in "]})":
            if not stack or stack.pop() != ch:
                raise ShortestSyntaxError(Diagnostic(line, "malformed JSON value"))
        elif ch == "," and not stack:
            items.append(value[start:i].strip())
            start = i + 1
    items.append(value[start:].strip())
    return items


def _split_sequence(value: str, line: int) -> list[str]:
    """Split a sequence on unquoted, top-level pipe characters."""
    parts: list[str] = []
    start = 0
    quote = False
    escaped = False
    stack: list[str] = []
    pairs = {"[": "]", "{": "}", "(": ")"}
    for i, ch in enumerate(value):
        if quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = False
            continue
        if ch == '"':
            quote = True
        elif ch in pairs:
            stack.append(pairs[ch])
        elif ch in "]})":
            if not stack or stack.pop() != ch:
                raise ShortestSyntaxError(Diagnostic(line, "malformed sequence value"))
        elif ch == "|" and not stack:
            parts.append(value[start:i].strip())
            start = i + 1
    parts.append(value[start:].strip())
    if len(parts) < 2 or any(not part for part in parts):
        raise ShortestSyntaxError(
            Diagnostic(
                line, "a sequence requires a quoted message and typed media after |"
            )
        )
    return parts


def _has_top_level_pipe(value: str) -> bool:
    """Return whether a pipe separates top-level values rather than quoted data."""
    quote = False
    escaped = False
    stack: list[str] = []
    pairs = {"[": "]", "{": "}", "(": ")"}
    for ch in value:
        if quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = False
            continue
        if ch == '"':
            quote = True
        elif ch in pairs:
            stack.append(pairs[ch])
        elif ch in "]})":
            if stack and stack[-1] == ch:
                stack.pop()
        elif ch == "|" and not stack:
            return True
    return False


def _parse_value(raw: str, line: int) -> Any:
    raw = raw.strip()
    if not raw:
        raise ShortestSyntaxError(Diagnostic(line, "empty positional value"))
    if raw.startswith('"'):
        return _decode_quoted(raw, line)
    if re.fullmatch(
        r"\{[A-Za-z][A-Za-z0-9_]*(?:(?:\.[A-Za-z][A-Za-z0-9_]*)|(?:\[(?:0|[1-9][0-9]*)\]))*\}",
        raw,
    ):
        return raw
    if raw.startswith("{"):
        try:
            return json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ShortestSyntaxError(
                Diagnostic(line, f"malformed JSON object: {exc.msg}")
            ) from exc
    if raw.startswith("["):
        if not raw.endswith("]"):
            raise ShortestSyntaxError(Diagnostic(line, "malformed array value"))
        inner = raw[1:-1].strip()
        if not inner:
            return []
        return [_parse_value(item, line) for item in _split_commas(inner, line)]
    if re.fullmatch(r"-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?", raw):
        return float(raw) if any(c in raw for c in ".eE") else int(raw)
    if raw == "true":
        return True
    if raw == "false":
        return False
    if raw == "null":
        return None
    if "=" in raw and re.match(r"^[A-Za-z_][\w-]*=", raw):
        raise ShortestSyntaxError(
            Diagnostic(
                line,
                "named parameter assignments are not canonical; use positional values",
            )
        )
    return raw


def _unquoted_colon(value: str) -> int | None:
    quoted = False
    escaped = False
    for index, char in enumerate(value):
        if quoted:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            quoted = True
        elif char == ":":
            return index
    return None


def _keyboard_component(raw: str, line: int) -> str:
    value = raw.strip()
    if not value:
        raise ShortestSyntaxError(
            Diagnostic(line, "keyboard label and callback value must be non-empty")
        )
    if value.startswith('"'):
        parsed = _parse_value(value, line)
        if not isinstance(parsed, str) or not parsed:
            raise ShortestSyntaxError(
                Diagnostic(line, "keyboard label and callback value must be non-empty strings")
            )
        return parsed
    if any(char.isspace() for char in value):
        raise ShortestSyntaxError(
            Diagnostic(line, "keyboard components containing whitespace must be quoted")
        )
    return value


def _parse_keyboard_shorthand(raw: str, line: int) -> list[tuple[str, str]] | None:
    raw = raw.strip()
    if not (raw.startswith("[") and raw.endswith("]")):
        return None
    inner = raw[1:-1].strip()
    if not inner:
        return None
    entries = _split_commas(inner, line)
    if any(entry.lstrip().startswith(("{", "[")) for entry in entries):
        return None
    delimiters = [_unquoted_colon(entry) for entry in entries]
    if not any(index is not None for index in delimiters):
        return None
    if any(index is None for index in delimiters):
        raise ShortestSyntaxError(
            Diagnostic(line, "keyboard entries must use Label:callback form")
        )
    buttons = []
    for entry, index in zip(entries, delimiters):
        assert index is not None
        label = _keyboard_component(entry[:index], line)
        callback = _keyboard_component(entry[index + 1 :], line)
        buttons.append((label, callback))
    return buttons


def _extract_modifiers(
    values: list[Any], line: int, *, allow: bool
) -> tuple[list[Any], tuple[str, ...]]:
    rest: list[Any] = []
    seen: dict[str, str] = {}
    mods: list[str] = []
    for value in values:
        key = value.lower() if isinstance(value, str) else ""
        if key not in _MODIFIERS:
            rest.append(value)
            continue
        if not allow:
            raise ShortestSyntaxError(
                Diagnostic(line, f"modifier {value!r} is not valid for this route")
            )
        param, setting = _MODIFIERS[key]
        family = (
            "parse_mode"
            if param == "parse_mode"
            else "notification"
            if param == "disable_notification"
            else "pin"
        )
        if family in seen:
            raise ShortestSyntaxError(
                Diagnostic(line, f"duplicate or conflicting {family} modifiers")
            )
        seen[family] = key
        mods.append(key)
    return rest, tuple(mods)


def _parse_atoms(raw: str, line: int) -> list[Any]:
    atoms = _split_atoms(raw, line)
    for atom in atoms:
        if not atom.startswith(('"', "{", "[")) and ("(" in atom or ")" in atom):
            raise ShortestSyntaxError(
                Diagnostic(
                    line,
                    "API method wrappers are not canonical; use a method-free route",
                )
            )
    return [_parse_value(atom, line) for atom in atoms]


def _schema_parameters(method: str, schema: dict[str, Any]) -> list[dict[str, Any]]:
    return schema_parameters(method, schema)


def _schema_type_names(types: Any) -> list[str]:
    if isinstance(types, str):
        return [types]
    if isinstance(types, (list, tuple)):
        return [type_name for type_name in types if isinstance(type_name, str)]
    return []


def _schema_value_matches(
    value: Any,
    type_name: str,
    schema: dict[str, Any],
    seen: frozenset[str] = frozenset(),
) -> bool:
    return value_matches(value, type_name, schema, seen)


def _validate_schema_types(
    route: str,
    values: list[Any],
    params: list[dict[str, Any]],
    names: list[str],
    line: int,
    schema: dict[str, Any],
) -> None:
    by_name = {p["name"]: p for p in params}
    for name, value in zip(names, values):
        definition = by_name.get(name)
        types = _schema_type_names(definition.get("types", ()) if definition else ())
        if not types:
            continue
        if not any(
            isinstance(type_name, str)
            and _schema_value_matches(value, type_name, schema)
            for type_name in types
        ):
            expected = " or ".join(str(type_name) for type_name in types)
            raise ShortestSyntaxError(
                Diagnostic(
                    line, f"invalid value for {name} in {route}: expected {expected}"
                )
            )


def _validate_api_values(
    route: str,
    method: str,
    values: list[Any],
    modifiers: tuple[str, ...],
    line: int,
    schema: dict[str, Any],
) -> None:
    params = _schema_parameters(method, schema)
    # DSL route arguments follow the exact schema snapshot used to build the
    # route map. Static convenience profiles must not override upstream order.
    names = [p["name"] for p in params]
    # The canonical shortcuts have a public compact order independent of API schema details.
    shortcut = route.lstrip("/")
    if shortcut in {"forward", "copy", "off", "updates"}:
        if values:
            raise ShortestSyntaxError(
                Diagnostic(line, f"/{shortcut} takes no positional values")
            )
        return
    if shortcut == "send":
        if not values or not isinstance(values[0], str):
            raise ShortestSyntaxError(Diagnostic(line, "/send requires quoted text"))
        if len(values) > 2:
            raise ShortestSyntaxError(
                Diagnostic(line, "/send accepts text and at most one keyboard list or reply_markup object")
            )
        if len(values) == 2 and (
            not isinstance(values[1], dict)
            and (
                not isinstance(values[1], list)
                or not (
                    all(isinstance(x, str) for x in values[1])
                    or all(isinstance(x, dict) for x in values[1])
                    or all(
                        isinstance(x, tuple)
                        and len(x) == 2
                        and all(isinstance(part, str) for part in x)
                        for x in values[1]
                    )
                )
            )
        ):
            raise ShortestSyntaxError(
                Diagnostic(
                    line,
                    "/send second value must be a reply_markup object, entities array, or list of Label:callback pairs",
                )
            )
        if len(values) == 2 and isinstance(values[1], list) and (
            all(isinstance(item, str) for item in values[1])
            or all(
                isinstance(item, tuple)
                and len(item) == 2
                and all(isinstance(part, str) for part in item)
                for item in values[1]
            )
        ):
            from .api import inline_keyboard

            try:
                buttons = values[1]
                inline_keyboard(*buttons)
            except ValueError as exc:
                raise ShortestSyntaxError(Diagnostic(line, str(exc))) from exc
        if len(values) == 2 and isinstance(values[1], list) and all(
            isinstance(item, dict) for item in values[1]
        ):
            for entity in values[1]:
                if (
                    not isinstance(entity.get("type"), str)
                    or isinstance(entity.get("offset"), bool)
                    or not isinstance(entity.get("offset"), int)
                    or isinstance(entity.get("length"), bool)
                    or not isinstance(entity.get("length"), int)
                ):
                    raise ShortestSyntaxError(
                        Diagnostic(
                            line,
                            "/send entities must contain type, integer offset, and integer length",
                        )
                    )
        return
    if shortcut in {
        "photo", "document", "video", "audio", "animation", "voice"
    }:
        if len(values) not in (1, 2):
            raise ShortestSyntaxError(
                Diagnostic(line, f"/{shortcut} requires media or caption, media")
            )
        if not isinstance(values[-1], str):
            raise ShortestSyntaxError(
                Diagnostic(
                    line,
                    f"/{shortcut} media must be a string, URL, file ID, or local path",
                )
            )
        if len(values) == 2:
            first = values[0]
            if not isinstance(first, str):
                raise ShortestSyntaxError(
                    Diagnostic(line, f"/{shortcut} caption must be text")
                )
            if (
                first.startswith(("http://", "https://", "attach://", "file_id:"))
                or "/" in first
                or "\\" in first
            ):
                raise ShortestSyntaxError(
                    Diagnostic(line, f"/{shortcut} uses caption first, then media")
                )
        return
    if shortcut == "location":
        if len(values) > 2:
            raise ShortestSyntaxError(
                Diagnostic(line, "too many positional values for /location")
            )
        if len(values) != 2:
            raise ShortestSyntaxError(
                Diagnostic(line, "/location requires latitude and longitude")
            )
        if any(
            isinstance(value, bool) or not isinstance(value, (int, float))
            for value in values
        ):
            raise ShortestSyntaxError(
                Diagnostic(line, "/location latitude and longitude must be numeric")
            )
        return
    if shortcut == "poll":
        if len(values) != 2 or not isinstance(values[1], list):
            raise ShortestSyntaxError(
                Diagnostic(line, "/poll requires a question and options array")
            )
        options = values[1]
        if not 2 <= len(options) <= 10:
            raise ShortestSyntaxError(
                Diagnostic(line, "poll options must contain 2–10 items")
            )
        if isinstance(options[0], str) and any(
            not isinstance(option, str) or not option for option in options
        ):
            raise ShortestSyntaxError(
                Diagnostic(line, "poll option labels must be non-empty strings")
            )
        return
    if shortcut == "album":
        if len(values) != 1 or not isinstance(values[0], list):
            raise ShortestSyntaxError(Diagnostic(line, "/album requires a media array"))
        items = values[0]
        if not 2 <= len(items) <= 10:
            raise ShortestSyntaxError(
                Diagnostic(line, "albums require 2–10 typed media entries")
            )
        from .api import _validate_media_group, media_group

        entries = []
        try:
            for item in items:
                if isinstance(item, dict):
                    entries.append(item)
                else:
                    media_type, media, caption = _parse_typed_media(item)
                    entries.append(
                        (media_type, media, caption)
                        if caption is not None
                        else (media_type, media)
                    )
            group = media_group(*entries)
            _validate_media_group(group)
        except (TypeError, ValueError) as exc:
            raise ShortestSyntaxError(
                Diagnostic(line, f"invalid album media: {exc}")
            ) from exc
        return
    if shortcut == "reply":
        if len(values) != 1:
            raise ShortestSyntaxError(
                Diagnostic(line, "/reply requires one quoted text value")
            )
        return
    if shortcut == "edit":
        if len(values) not in (2, 3) or not isinstance(values[0], str):
            raise ShortestSyntaxError(
                Diagnostic(
                    line,
                    "/edit requires text and an inline message ID or two message identifiers",
                )
            )
        def integer_id(value: Any) -> bool:
            return isinstance(value, int) and not isinstance(value, bool)

        def placeholder_id(value: Any) -> bool:
            return isinstance(value, str) and re.fullmatch(
                r"\{[A-Za-z][A-Za-z0-9_]*(?:(?:\.[A-Za-z][A-Za-z0-9_]*)|(?:\[(?:0|[1-9][0-9]*)\]))*\}",
                value,
            ) is not None

        if len(values) == 2:
            target = values[1]
            if (
                not isinstance(target, str)
                or not target
                or re.fullmatch(r"-?\d+", target)
                or target.startswith(("-", "@"))
                or target == "{chat_id}"
            ):
                raise ShortestSyntaxError(
                    Diagnostic(line, "/edit second value must be an inline message ID")
                )
        else:
            first, second = values[1:]
            def chat_reference(value: Any) -> bool:
                return (
                    value == "{chat_id}"
                    or (isinstance(value, str) and value.startswith(("-", "@")))
                    or (integer_id(value) and value < 0)
                )

            def message_reference(value: Any) -> bool:
                return integer_id(value) or placeholder_id(value)

            valid_pair = (
                chat_reference(first) and message_reference(second)
            ) or (chat_reference(second) and message_reference(first))
            if not (
                valid_pair or (integer_id(first) and integer_id(second))
            ):
                raise ShortestSyntaxError(
                    Diagnostic(
                        line,
                        "/edit identifiers must be numeric IDs or a chat target and message ID",
                    )
                )
        return
    if shortcut == "ban":
        if len(values) != 1:
            raise ShortestSyntaxError(Diagnostic(line, "/ban requires a user ID"))
        return
    if shortcut == "count":
        if len(values) != 1:
            raise ShortestSyntaxError(Diagnostic(line, "/count requires a chat ID"))
        return
    if len(values) > len(names):
        raise ShortestSyntaxError(
            Diagnostic(line, f"too many positional values for {route}")
        )
    if "chat_id" in {
        p["name"]
        for p in params
        if p.get("required") is True or p.get("optional") is False
    } and len(values) < len(names):
        names = [name for name in names if name != "chat_id"]
        if len(values) > len(names):
            raise ShortestSyntaxError(
                Diagnostic(line, f"too many positional values for {route}")
            )
    _validate_schema_types(route, values, params, names, line, schema)
    supplied = set(names[: len(values)])
    required = {
        p["name"]
        for p in params
        if p.get("required") is True or p.get("optional") is False
    }
    missing = required - supplied - _CONTEXT_PARAMETERS
    if missing:
        raise ShortestSyntaxError(
            Diagnostic(
                line, "missing required parameter(s): " + ", ".join(sorted(missing))
            )
        )


def _parse_block(
    statement: str, line: int, source: str, start_offset: int
) -> tuple[Block, int]:
    match = re.fullmatch(
        r"\s*@([A-Za-z][A-Za-z0-9]*)\s+([A-Za-z_][A-Za-z0-9_-]*)(.*?)\{\s*",
        statement,
        re.S,
    )
    if not match:
        raise ShortestSyntaxError(
            Diagnostic(line, "block must be @language name [requires package, ...] {")
        )
    language, name, tail = match.groups()
    if language != _HOST_LANGUAGE:
        raise ShortestSyntaxError(
            Diagnostic(
                line,
                f"unsupported language block {language!r}; ll-py shortest syntax only permits @py blocks",
            )
        )
    dependencies: list[str] = []
    tail = tail.strip()
    if tail:
        dep_match = re.fullmatch(r"requires\s+(.+)", tail)
        if not dep_match:
            raise ShortestSyntaxError(
                Diagnostic(
                    line, "block dependencies must use requires package, package"
                )
            )
        dependencies = [part.strip() for part in dep_match.group(1).split(",")]
        if not dependencies or any(
            not re.fullmatch(
                r"[A-Za-z0-9_.-]+(?:\s*(?:==|>=|<=|!=|~=|>|<)\s*[A-Za-z0-9_.+!*_-]+)?",
                p,
            )
            for p in dependencies
        ):
            raise ShortestSyntaxError(
                Diagnostic(line, "malformed requires dependency list")
            )
        if len(set(dependencies)) != len(dependencies):
            raise ShortestSyntaxError(
                Diagnostic(line, "duplicate dependency in requires list")
            )
    open_pos = start_offset + statement.find("{")
    depth = 1
    i = open_pos + 1
    quote: str | None = None
    escaped = False
    line_comment = False
    block_comment = False
    while i < len(source):
        ch = source[i]
        nxt = source[i : i + 2]
        if line_comment:
            if ch == "\n":
                line_comment = False
        elif block_comment:
            if nxt == "*/":
                block_comment = False
                i += 1
        elif quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == quote:
                quote = None
        elif nxt == "/*":
            block_comment = True
            i += 1
        elif (
            nxt == "//"
            or (language == "py" and ch == "#")
            or (language == "lua" and nxt == "--")
        ):
            line_comment = True
            if nxt in {"//", "--"}:
                i += 1
        elif ch in {'"', "'", "`"}:
            quote = ch
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                after = source[
                    i + 1 : source.find("\n", i + 1)
                    if "\n" in source[i + 1 :]
                    else len(source)
                ]
                if after.strip() and not after.lstrip().startswith("//"):
                    raise ShortestSyntaxError(
                        Diagnostic(
                            line + source[open_pos:i].count("\n"),
                            "unexpected text after native block",
                        )
                    )
                content = source[open_pos + 1 : i]
                return Block(language, name, tuple(dependencies), content, line), i + 1
        i += 1
    raise ShortestSyntaxError(Diagnostic(line, "unterminated language block"))


def parse(source: str, *, schema: dict[str, Any] | None = None) -> Program:
    schema = schema or BUILTIN_SCHEMA
    route_map = canonical_route_map(schema)
    routes: list[Route] = []
    blocks: list[Block] = []
    diagnostics: list[Diagnostic] = []
    seen_routes: set[str] = set()
    seen_blocks: set[tuple[str, str]] = set()
    offset = 0
    index = 0
    while index < len(source):
        line_start = index
        end_line = source.find("\n", index)
        if end_line < 0:
            end_line = len(source)
        raw_line = source[index:end_line]
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("//"):
            index = end_line + (end_line < len(source))
            continue
        line_number = source.count("\n", 0, index) + 1
        if stripped.startswith("@"):
            # Header may only occupy one source line; the block body is scanned as native code.
            stmt, stmt_line, stmt_offset = (
                stripped,
                line_number,
                index + len(raw_line) - len(raw_line.lstrip()),
            )
            try:
                block, next_offset = _parse_block(stmt, stmt_line, source, stmt_offset)
                key = (block.language, block.name)
                if key in seen_blocks:
                    diagnostics.append(
                        Diagnostic(
                            line_number,
                            f"duplicate block declaration: {block.language}:{block.name}",
                        )
                    )
                else:
                    seen_blocks.add(key)
                blocks.append(block)
                index = next_offset
                continue
            except ShortestSyntaxError as exc:
                diagnostics.extend(exc.diagnostics)
                index = end_line + (end_line < len(source))
                continue
        # Collect just this multiline statement; a later native block is opaque code.
        quote = False
        escaped = False
        stack: list[str] = []
        end = index
        while end < len(source):
            ch = source[end]
            if quote:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == '"':
                    quote = False
            elif ch == '"':
                quote = True
            elif source.startswith("//", end) and (
                end == index or source[end - 1].isspace()
            ):
                nl = source.find("\n", end)
                end = len(source) if nl < 0 else nl
                continue
            elif ch in "[{(":
                stack.append({"[": "]", "{": "}", "(": ")"}[ch])
            elif ch in "]})" and stack and stack[-1] == ch:
                stack.pop()
            elif ch == "\n" and not stack:
                break
            end += 1
        if quote or stack:
            diagnostics.append(
                Diagnostic(
                    line_number, "unterminated string or unbalanced API/JSON delimiters"
                )
            )
            break
        statement = source[index:end].strip()
        stmt_line = line_number
        next_index = end + (end < len(source))
        try:
            _parse_route(statement, stmt_line, routes, seen_routes, route_map, schema)
        except ShortestSyntaxError as exc:
            diagnostics.extend(exc.diagnostics)
        index = next_index
    # Routes to named blocks and block-only catch-all rules are checked after declarations.
    known_blocks = {(b.language, b.name) for b in blocks}
    for route in routes:
        if (
            route.kind == "block"
            and tuple(route.target.split(":", 1)) not in known_blocks
        ):
            diagnostics.append(
                Diagnostic(route.line, f"unknown language block target: {route.target}")
            )
    if not routes and len(blocks) > 1:
        diagnostics.append(
            Diagnostic(
                blocks[0].line, "a block-only bot requires exactly one language block"
            )
        )
    if diagnostics:
        raise ShortestSyntaxError(diagnostics)
    return Program(tuple(routes), tuple(blocks))


def _parse_route(
    statement: str,
    line: int,
    routes: list[Route],
    seen: set[str],
    route_map: dict[str, str],
    schema: dict[str, Any],
) -> None:
    statement = _strip_comment(statement).strip()
    if not statement:
        return
    if ">" in statement:
        raise ShortestSyntaxError(
            Diagnostic(
                line,
                "the > and => separators are not canonical; use a quoted reply or method-free API action",
            )
        )
    atoms = _split_atoms(statement, line)
    if not atoms:
        return
    pattern = atoms[0]
    if pattern in {"route", "handle", "on"}:
        raise ShortestSyntaxError(
            Diagnostic(line, f"{pattern!r} is not a canonical route form")
        )
    if pattern.startswith("event:"):
        raise ShortestSyntaxError(
            Diagnostic(
                line, "event: prefixes are not source syntax; use the direct event name"
            )
        )
    if not re.fullmatch(
        r"(?:/[A-Za-z0-9][A-Za-z0-9_-]*|[A-Za-z_][A-Za-z0-9_]*(?::[^\s]+)?)", pattern
    ):
        raise ShortestSyntaxError(
            Diagnostic(line, f"malformed route pattern {pattern!r}")
        )
    if pattern.startswith("/") and pattern == "/":
        raise ShortestSyntaxError(
            Diagnostic(line, "slash route must have a command or API route name")
        )
    if pattern.startswith("/"):
        route_name = pattern[1:]
        method = route_map.get(route_name)
        if route_name == "reply":
            method = "sendMessage"
    else:
        method = None
        route_name = ""
    if ":" in pattern and not pattern.startswith("/"):
        event, payload = pattern.split(":", 1)
        if event not in _EVENT_KEYS or not payload:
            raise ShortestSyntaxError(
                Diagnostic(
                    line, f"unknown event or empty payload filter in route {pattern!r}"
                )
            )
    elif (
        not pattern.startswith("/") and pattern != "text" and pattern not in _EVENT_KEYS
    ):
        raise ShortestSyntaxError(
            Diagnostic(line, f"unknown route/event pattern: {pattern}")
        )
    if pattern in seen:
        raise ShortestSyntaxError(Diagnostic(line, f"duplicate route: {pattern}"))
    raw_action = statement[len(atoms[0]) :].strip()
    if not raw_action:
        if method is not None:
            _validate_api_values(pattern, method, [], (), line, schema)
            seen.add(pattern)
            routes.append(Route(pattern, "api", method, line=line))
            return
        raise ShortestSyntaxError(
            Diagnostic(
                line,
                "route requires a quoted reply, API values, or language-block target",
            )
        )
    if raw_action.startswith(("route ", "handle ", "on ")):
        raise ShortestSyntaxError(
            Diagnostic(line, "route/handle/on declarations are not canonical")
        )
    if pattern in {"callback_query"} or pattern.startswith("callback_query:"):
        parsed = _parse_atoms(raw_action, line)
        if (
            len(parsed) not in (1, 2)
            or not isinstance(parsed[0], str)
            or (len(parsed) == 2 and str(parsed[1]).lower() != "alert")
        ):
            raise ShortestSyntaxError(
                Diagnostic(line, "callback_query response is text plus optional alert")
            )
        kind, target, values, modifiers = (
            "event_api",
            "callback_query",
            tuple(parsed),
            (),
        )
    elif pattern in {"inline_query"} or pattern.startswith("inline_query:"):
        parsed = _parse_atoms(raw_action, line)
        if len(parsed) != 1 or not isinstance(parsed[0], list) or len(parsed[0]) > 50:
            raise ShortestSyntaxError(
                Diagnostic(
                    line,
                    "inline_query response requires a results array with 0–50 items",
                )
            )
        kind, target, values, modifiers = "event_api", "inline_query", tuple(parsed), ()
    elif _has_top_level_pipe(raw_action):
        parts = _split_sequence(raw_action, line)
        first = _split_atoms(parts[0], line)
        if not first or not first[0].startswith('"'):
            raise ShortestSyntaxError(
                Diagnostic(line, "a sequence must start with a quoted message")
            )
        message = _parse_value(first[0], line)
        if not isinstance(message, str):
            raise ShortestSyntaxError(
                Diagnostic(line, "a sequence must start with a quoted message")
            )
        first_values = [_parse_value(item, line) for item in first[1:]]
        first_values, modifiers = _extract_modifiers(first_values, line, allow=True)
        if first_values:
            raise ShortestSyntaxError(
                Diagnostic(line, "unexpected value in sequence's initial message")
            )
        media_values: list[dict[str, Any]] = []
        for part in parts[1:]:
            tokens = _split_atoms(part, line)
            if not tokens:
                raise ShortestSyntaxError(
                    Diagnostic(line, "empty typed media sequence segment")
                )
            match = re.fullmatch(r"(photo|video|audio|document):(.+)", tokens[0], re.S)
            if not match:
                raise ShortestSyntaxError(
                    Diagnostic(
                        line,
                        "typed sequence media must be photo:, video:, audio:, or document:",
                    )
                )
            media: dict[str, Any] = {
                "type": match.group(1),
                "media": _parse_value(match.group(2), line),
            }
            if len(tokens) > 2:
                raise ShortestSyntaxError(
                    Diagnostic(
                        line,
                        "typed media segment accepts media and optional quoted caption",
                    )
                )
            if len(tokens) == 2:
                caption = _parse_value(tokens[1], line)
                if not isinstance(caption, str):
                    raise ShortestSyntaxError(
                        Diagnostic(line, "typed media caption must be quoted")
                    )
                media["caption"] = caption
            media_values.append(media)
        kind, target, values = "sequence", pattern, (message, *media_values)
    elif raw_action.startswith('"'):
        quoted_atom = _split_atoms(raw_action, line)
        first_value = _parse_value(quoted_atom[0], line)
        if not isinstance(first_value, str):
            raise ShortestSyntaxError(
                Diagnostic(line, "inline reply must be a quoted string")
            )
        suffix_values = []
        for atom in quoted_atom[1:]:
            keyboard = (
                _parse_keyboard_shorthand(atom, line)
                if route_name == "send"
                else None
            )
            suffix_values.append(
                keyboard if keyboard is not None else _parse_value(atom, line)
            )
        # A slash API route is always interpreted as an API action, not an inline command reply.
        if method is None and (not pattern.startswith("/") or pattern not in {"/send"}):
            suffix_values, modifiers = _extract_modifiers(
                suffix_values, line, allow=True
            )
            if suffix_values:
                raise ShortestSyntaxError(
                    Diagnostic(
                        line,
                        "unexpected value after inline reply; use only canonical modifiers",
                    )
                )
            kind, target, values = "inline", pattern, (first_value,)
        else:
            values = [first_value, *suffix_values]
            values, modifiers = _extract_modifiers(
                values, line, allow=route_name in {"send", "poll"}
            )
            if method is None:
                raise ShortestSyntaxError(
                    Diagnostic(line, f"unknown canonical API route: {pattern}")
                )
            _validate_api_values(pattern, method, values, modifiers, line, schema)
            kind, target = "api", method
            values = tuple(values)
    else:
        # Named language target is the only non-quoted value form outside API routes.
        block_target = re.fullmatch(
            r"([A-Za-z][A-Za-z0-9]*):([A-Za-z_][A-Za-z0-9_-]*)", raw_action
        )
        if block_target and block_target.group(1) != _HOST_LANGUAGE:
            raise ShortestSyntaxError(
                Diagnostic(
                    line,
                    f"unsupported language block target {raw_action!r}; ll-py shortest syntax only permits py:name",
                )
            )
        if block_target and block_target.group(1) == _HOST_LANGUAGE:
            kind, target, values, modifiers = "block", raw_action, (), ()
        else:
            if method is None:
                if pattern.startswith("/"):
                    raise ShortestSyntaxError(
                        Diagnostic(line, f"unknown route or API action: {pattern}")
                    )
                raise ShortestSyntaxError(
                    Diagnostic(
                        line,
                        "non-API routes require a quoted reply or a language-block target",
                    )
                )
            parsed = _parse_atoms(raw_action, line)
            parsed, modifiers = _extract_modifiers(
                parsed, line, allow=route_name in {"send", "poll"}
            )
            _validate_api_values(pattern, method, parsed, modifiers, line, schema)
            kind, target, values = "api", method, tuple(parsed)
    seen.add(pattern)
    routes.append(Route(pattern, kind, target, tuple(values), tuple(modifiers), line))


def _interpolate(value: Any, ctx: Any) -> Any:
    if isinstance(value, str):
        return (
            ctx.interpolate(value)
            if re.search(
                r"\{[A-Za-z][A-Za-z0-9_]*(?:(?:\.[A-Za-z][A-Za-z0-9_]*)|(?:\[(?:0|[1-9][0-9]*)\]))*\}",
                value,
            )
            else value
        )
    if isinstance(value, list):
        return [_interpolate(item, ctx) for item in value]
    if isinstance(value, tuple):
        return tuple(_interpolate(item, ctx) for item in value)
    if isinstance(value, dict):
        return {key: _interpolate(item, ctx) for key, item in value.items()}
    return value


def _parse_keyboard(items: list[Any]) -> list[str]:
    result = []
    for item in items:
        if not isinstance(item, str) or ":" not in item:
            raise ValueError("keyboard entries must use Label:callback form")
        label, callback = item.split(":", 1)
        if not label or not callback:
            raise ValueError("keyboard label and callback value must be non-empty")
        result.append(item)
    return result


def _parse_typed_media(item: Any) -> tuple[str, Any, str | None]:
    if isinstance(item, str):
        match = re.fullmatch(r"(photo|video|audio|document):(.+)", item, re.S)
        if not match:
            raise ValueError(f"malformed typed media entry {item!r}")
        return match.group(1), match.group(2), None
    raise ValueError(
        "media entries must use type:value shorthand or a JSON media object"
    )


def _modifier_kwargs(
    modifiers: tuple[str, ...], method: str | None = None
) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for modifier in modifiers:
        key, value = _MODIFIERS[modifier]
        if key == "pin":
            continue
        if key == "parse_mode" and method == "sendPoll":
            key = "question_parse_mode"
        result.setdefault(key, value)
    return result


def _make_handler(route: Route) -> Callable[[Any], Any]:
    async def handler(ctx: Any) -> Any:
        values = [_interpolate(value, ctx) for value in route.values]
        if route.kind == "inline":
            return await ctx.send(values[0], *route.modifiers)
        if route.kind == "sequence":
            results = [await ctx.send(values[0], *route.modifiers)]
            for media in values[1:]:
                name = media["type"]
                args = (
                    [media["caption"], media["media"]]
                    if "caption" in media
                    else [media["media"]]
                )
                results.append(await ctx.api_action("/" + name, *args))
            return results
        if route.kind == "event_api":
            if route.target == "callback_query":
                return await ctx.callback_query(*values)
            return await ctx.inline_query(values[0])
        if route.kind == "block":
            return await _execute_block(ctx, route.target)
        if route.kind != "api":
            raise RuntimeError(f"unknown parsed route kind: {route.kind}")
        name = route.pattern.lstrip("/")
        if name == "album" and values and isinstance(values[0], list):
            from .api import media_group

            media = []
            for item in values[0]:
                if isinstance(item, dict):
                    media.append(item)
                else:
                    kind, source, caption = _parse_typed_media(item)
                    media.append(
                        {
                            "type": kind,
                            "media": source,
                            **({"caption": caption} if caption else {}),
                        }
                    )
            values[0] = media
        if name == "poll" and len(values) > 1 and isinstance(values[1], list):
            values[1] = [
                ("true" if value else "false")
                if isinstance(value, bool)
                else str(value)
                if isinstance(value, (int, float))
                else value
                for value in values[1]
            ]
        if name == "edit":
            return await ctx.call(
                "editMessageText",
                text=values[0],
                **_edit_target_parameters(values, route.values),
            )
        send_kwargs = _modifier_kwargs(route.modifiers, route.target)
        if name == "send" and len(values) > 1:
            if isinstance(values[1], dict):
                send_kwargs["reply_markup"] = values.pop(1)
            elif isinstance(values[1], list) and all(
                isinstance(item, dict) for item in values[1]
            ):
                send_kwargs["entities"] = values.pop(1)
            elif isinstance(values[1], list) and all(
                isinstance(item, tuple) for item in values[1]
            ):
                from .api import inline_keyboard

                send_kwargs["reply_markup"] = inline_keyboard(*values.pop(1))
            elif isinstance(values[1], list):
                send_kwargs["reply_markup"] = _parse_keyboard(values.pop(1))
        # api_action handles both canonical shortcuts and generic schema-ordered
        # routes, including implicit context chat_id insertion for any method.
        result = await ctx.api_action(
            "/" + name, *values, **send_kwargs
        )
        if "pin" in route.modifiers:
            # Generic route send-like actions are pinned only when they return a message id.
            if not isinstance(result, dict) or result.get("message_id") is None:
                raise ValueError(
                    "pin modifier requires a send method returning a message_id"
                )
            await ctx.call(
                "pinChatMessage",
                chat_id=(result.get("chat") or {}).get("id", ctx.chat_id),
                message_id=result["message_id"],
                disable_notification=bool(
                    _modifier_kwargs(route.modifiers).get("disable_notification", False)
                ),
            )
        return result

    return handler


async def _execute_block(ctx: Any, target: str) -> Any:
    language, name = target.split(":", 1)
    block = next(
        (
            item
            for item in getattr(ctx.bot, "_shortest_blocks", ())
            if item.language == language and item.name == name
        ),
        None,
    )
    if block is None:
        raise ValueError(f"unknown native block {target}")
    for declaration in block.dependencies:
        package = re.split(r"\s*(?:==|>=|<=|!=|~=|>|<)\s*", declaration, maxsplit=1)[0]
        try:
            importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError as exc:
            raise RuntimeError(
                f"required Python package {package!r} is not installed (declared by @py {name})"
            ) from exc
    env = os.environ.copy()
    env["LAZYGRAM_TEXT"] = str(ctx.text)
    env["LAZYGRAM_CHAT_ID"] = "" if ctx.chat_id is None else str(ctx.chat_id)
    env["LAZYGRAM_UPDATE"] = json.dumps(
        ctx.update, ensure_ascii=False, separators=(",", ":")
    )

    def execute() -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory(prefix="ll-py-block-") as tmp:
            file = Path(tmp) / "block.py"
            file.write_text(block.source, encoding="utf-8")
            return subprocess.run(
                [sys.executable, str(file)],
                cwd=tmp,
                env=env,
                text=True,
                capture_output=True,
                timeout=60,
                check=False,
            )

    completed = await asyncio.to_thread(execute)
    if completed.returncode:
        raise RuntimeError(
            f"@py {name} exited {completed.returncode}: {completed.stderr.strip()}"
        )
    output = completed.stdout
    if output and ctx.chat_id is not None:
        return await ctx.send(output.rstrip("\n"))
    return output


def register(
    bot: Any,
    program: Program,
    *,
    source_dir: str | Path,
    allow_blocks: set[str] | None = None,
) -> None:
    """Attach a validated program to a normal ll-py Bot instance."""
    source_root = Path(source_dir).resolve()
    if not source_root.is_dir():
        raise ValueError("Shortest source_dir must be an existing directory")
    if getattr(bot.api, "file_root", None) is None:
        bot.api.file_root = source_root
    allowed = allow_blocks or set()
    if program.blocks:
        for block in program.blocks:
            key = f"{block.language}:{block.name}"
            if key not in allowed:
                raise PermissionError(
                    f"native block {key} is denied; pass --allow-block {key} to grant it"
                )
    bot._shortest_blocks = program.blocks
    if getattr(bot.api, "schema", None) is None:
        bot.api.schema = BUILTIN_SCHEMA
    for route in program.routes:
        handler = _make_handler(route)
        if route.pattern == "text":
            bot.text()(handler)
        elif route.pattern.startswith("/"):
            bot.route(route.pattern)(handler)
        else:
            event, sep, payload = route.pattern.partition(":")
            bot.on(event, payload if sep else None)(handler)
    if not program.routes and len(program.blocks) == 1:
        block = program.blocks[0]
        for event in _EVENT_KEYS:
            bot.on(event)(
                _make_handler(
                    Route(
                        event,
                        "block",
                        f"{block.language}:{block.name}",
                        line=block.line,
                    )
                )
            )


def load_builtin_schema() -> dict[str, Any]:
    """Return the current remotely fetched schema (cached in memory)."""
    return fetch_schema()
