"""Shared recursive validation against normalized remote Telegram API metadata."""

from __future__ import annotations

import os
import re
from typing import Any

# Telegram documents request_user as a legacy spelling of request_users.
_FIELD_ALIASES = {
    "KeyboardButton": {"request_user": "request_users"},
}
_TYPE_ALIASES = {
    "KeyboardButtonRequestUser": "KeyboardButtonRequestUsers",
}


def schema_parameters(method: str, schema: dict[str, Any]) -> list[dict[str, Any]]:
    methods = schema.get("methods", {})
    definition = (
        methods.get(method)
        if isinstance(methods, dict)
        else next(
            (
                row
                for row in methods
                if isinstance(row, dict) and row.get("name") == method
            ),
            None,
        )
    )
    if not isinstance(definition, dict):
        return []
    fields = definition.get("parameters", definition.get("params", []))
    if isinstance(fields, dict):
        return [
            {"name": str(name), "required": bool(spec), "types": ()}
            for name, spec in fields.items()
        ]
    if not isinstance(fields, list):
        return []
    result = []
    for item in fields:
        if isinstance(item, dict) and isinstance(item.get("name"), str):
            row = dict(item)
            row.setdefault("types", row.get("type", ()))
            result.append(row)
    return result


def _types(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, (tuple, list)):
        return [item for item in value if isinstance(item, str)]
    return []


def _object_fields(raw: Any) -> dict[str, dict[str, Any]] | None:
    if isinstance(raw, dict):
        raw = raw.get("fields", raw.get("properties", raw.get("parameters", raw)))
    if isinstance(raw, dict):
        return {
            str(name): (dict(spec) if isinstance(spec, dict) else {"types": spec})
            for name, spec in raw.items()
        }
    if isinstance(raw, list):
        return {
            row["name"]: dict(row)
            for row in raw
            if isinstance(row, dict) and isinstance(row.get("name"), str)
        }
    return None


def value_matches(
    value: Any,
    type_name: str,
    schema: dict[str, Any],
    seen: frozenset[str] = frozenset(),
) -> bool:
    if isinstance(value, str) and re.fullmatch(
        r"\{[A-Za-z][A-Za-z0-9_]*(?:(?:\.[A-Za-z][A-Za-z0-9_]*)|(?:\[(?:0|[1-9][0-9]*)\]))*\}",
        value,
    ):
        return True
    for union_item in type_name.split("|"):
        union_item = union_item.strip()
        if union_item.startswith("Array of "):
            item_type = union_item[len("Array of ") :].strip()
            if isinstance(value, (list, tuple)) and all(
                any(
                    value_matches(item, option.strip(), schema, seen)
                    for option in item_type.split("|")
                )
                for item in value
            ):
                return True
            continue
        if union_item == "Integer":
            if isinstance(value, int) and not isinstance(value, bool):
                return True
            continue
        if union_item == "Float":
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return True
            continue
        if union_item == "Boolean":
            if isinstance(value, bool):
                return True
            continue
        if union_item == "String":
            if isinstance(value, str):
                return True
            continue
        if union_item == "InputFile":
            if isinstance(value, (str, os.PathLike)):
                return True
            continue
        if not isinstance(value, dict):
            continue
        objects = schema.get("objects", {})
        fields = (
            _object_fields(objects.get(union_item))
            if isinstance(objects, dict)
            else None
        )
        if fields is None or union_item in seen:
            return True
        aliases = _FIELD_ALIASES.get(union_item, {})
        normalized: dict[str, Any] = {}
        for key, item in value.items():
            canonical = aliases.get(key, key)
            if canonical in normalized:
                break
            normalized[canonical] = item
        else:
            if set(normalized) - set(fields):
                continue
            if any(
                field.get("required") is True or field.get("optional") is False
                for name, field in fields.items()
                if name not in normalized
            ):
                continue
            valid = True
            for name, item in normalized.items():
                field_types = _types(
                    fields[name].get("types", fields[name].get("type", ()))
                )
                if field_types and not any(
                    value_matches(item, option, schema, seen | {union_item})
                    for option in field_types
                ):
                    valid = False
                    break
            if valid:
                return True
    return False


def normalize_aliases(value: Any) -> Any:
    """Copy nested request values while translating documented legacy names."""
    if isinstance(value, dict):
        normalized = {}
        for key, item in value.items():
            canonical = "request_users" if key == "request_user" else key
            if canonical in normalized:
                raise ValueError(f"duplicate values for aliased field {canonical}")
            if canonical == "type" and isinstance(item, str):
                item = _TYPE_ALIASES.get(item, item)
            normalized[canonical] = normalize_aliases(item)
        return normalized
    if isinstance(value, list):
        return [normalize_aliases(item) for item in value]
    if isinstance(value, tuple):
        return [normalize_aliases(item) for item in value]
    return value


def validate_parameters(
    method: str,
    params: dict[str, Any],
    schema: dict[str, Any],
    *,
    allow_unknown_parameters: bool = False,
) -> dict[str, Any]:
    """Validate fields and return a normalized request mapping."""
    params = normalize_aliases(params)
    definitions = schema_parameters(method, schema)
    if not definitions:
        return params
    aliases = {
        "getChatMembersCount": "getChatMemberCount",
        "kickChatMember": "banChatMember",
    }
    method = aliases.get(method, method)
    names = {item["name"] for item in definitions}
    supplied = dict(params)
    # Legacy top-level aliases are accepted only when the canonical field is absent.
    for old, new in (("disable_web_page_preview", "link_preview_options"),):
        if old in supplied and new in names and new not in supplied:
            supplied[new] = {"is_disabled": supplied.pop(old)}
    unknown = set(supplied) - names
    if unknown and not allow_unknown_parameters:
        raise ValueError(
            f"unknown parameter(s) for {method}: {', '.join(sorted(unknown))}"
        )
    required = {
        item["name"]
        for item in definitions
        if item.get("required") is True or item.get("optional") is False
    }
    missing = required - set(supplied)
    if missing:
        raise ValueError(
            f"missing required parameter(s) for {method}: {', '.join(sorted(missing))}"
        )
    for item in definitions:
        name = item["name"]
        if name not in supplied or supplied[name] is None:
            continue
        expected = _types(item.get("types", item.get("type", ())))
        if expected and not any(
            value_matches(supplied[name], candidate, schema) for candidate in expected
        ):
            raise ValueError(
                f"invalid value for {name} in {method}: expected {' or '.join(expected)}"
            )
    return supplied
