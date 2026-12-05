from __future__ import annotations

import asyncio
import copy
import contextvars
import inspect
import logging
import math
import re
import signal
from dataclasses import dataclass
from typing import Any, Awaitable, Callable
from .scheduler import IntervalScheduler

Handler = Callable[["UpdateContext"], Awaitable[Any]]
_LOG = logging.getLogger(__name__)
UpdateTransform = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]
UpdateAuthorizer = Callable[[dict[str, Any]], bool | Awaitable[bool]]
PolicyHook = Callable[[dict[str, Any]], Any | Awaitable[Any]]
_PLACEHOLDER = re.compile(
    r"\{([a-zA-Z][a-zA-Z0-9_]*(?:(?:\.[a-zA-Z][a-zA-Z0-9_]*)|(?:\[(?:0|[1-9][0-9]*)\]))*)\}"
)
_EVENT_KEYS = (
    "message",
    "edited_message",
    "channel_post",
    "edited_channel_post",
    "business_message",
    "edited_business_message",
    "deleted_business_messages",
    "callback_query",
    "inline_query",
    "chosen_inline_result",
    "shipping_query",
    "pre_checkout_query",
    "my_chat_member",
    "chat_member",
    "chat_join_request",
    "poll",
    "poll_answer",
    "message_reaction",
    "message_reaction_count",
    "chat_boost",
    "removed_chat_boost",
    "business_connection",
    "purchased_paid_media",
    "guest_message",
    "widget_query",
    "shared_widget_query",
    "managed_bot",
    "subscription",
    "stopped_message_generation",
)
_SCALAR_FIELDS = (
    "text",
    "chat_id",
    "callback_query_id",
    "inline_query_id",
    "shipping_query_id",
    "pre_checkout_query_id",
    "event_id",
    "update_id",
    "user_id",
    "message_id",
    "data",
    "query",
    "invoice_payload",
)


def _edit_target_parameters(
    values: list[Any] | tuple[Any, ...], source_values=None
) -> dict[str, Any]:
    """Map compact /edit identifiers to Telegram's mutually exclusive target fields."""
    if len(values) == 2:
        return {"inline_message_id": values[1]}
    if len(values) != 3:
        raise TypeError(
            "/edit requires text and an inline message ID or two message identifiers"
        )

    source = values if source_values is None else source_values
    first, second = source[1], source[2]

    def explicit_chat(value: Any) -> bool:
        if value == "{chat_id}":
            return True
        if isinstance(value, int) and not isinstance(value, bool):
            return value < 0
        return isinstance(value, str) and value.startswith(("-", "@"))

    if explicit_chat(first):
        chat_id, message_id = values[1], values[2]
    elif explicit_chat(second):
        chat_id, message_id = values[2], values[1]
    else:
        try:
            first_number, second_number = int(first), int(second)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "/edit identifiers must identify a chat/message pair"
            ) from exc
        if (
            str(first).strip() != str(first_number)
            or str(second).strip() != str(second_number)
        ):
            raise ValueError("/edit identifiers must identify a chat/message pair")
        chat_id, message_id = (
            (values[1], values[2])
            if first_number >= second_number
            else (values[2], values[1])
        )
    return {"chat_id": chat_id, "message_id": message_id}


def _is_context_scalar(value: Any) -> bool:
    return isinstance(value, (str, int, float)) and not isinstance(value, bool)


@dataclass(slots=True)
class UpdateContext:
    bot: Any
    update: dict[str, Any]
    text: str = ""
    chat_id: int | str | None = None
    event_name: str | None = None

    def field(self, name: str) -> str | None:
        """Return an available bounded scalar context field, or None if absent."""
        if name not in _SCALAR_FIELDS and not (
            self.event_name and name == f"{self.event_name}_id"
        ):
            return None
        fields: dict[str, Any] = {
            "text": self.text,
            "chat_id": self.chat_id,
            "update_id": self.update.get("update_id"),
        }
        event = self.update.get(self.event_name, {}) if self.event_name else {}
        if isinstance(event, dict):
            for key in (
                "id",
                "data",
                "query",
                "invoice_payload",
                "message_id",
                "chat_id",
                "user_id",
            ):
                value = event.get(key)
                if _is_context_scalar(value):
                    fields[key] = value
            if _is_context_scalar(event.get("id")):
                fields["event_id"] = event["id"]
                fields[f"{self.event_name}_id"] = event["id"]
            sender = event.get("from")
            if isinstance(sender, dict) and _is_context_scalar(sender.get("id")):
                fields["user_id"] = sender["id"]
            user = event.get("user")
            if isinstance(user, dict) and _is_context_scalar(user.get("id")):
                fields["user_id"] = user["id"]
            chat = event.get("chat")
            if isinstance(chat, dict) and _is_context_scalar(chat.get("id")):
                fields["chat_id"] = chat["id"]
            message = event.get("message")
            if isinstance(message, dict):
                if _is_context_scalar(message.get("message_id")):
                    fields["message_id"] = message["message_id"]
                chat = message.get("chat")
                if isinstance(chat, dict) and _is_context_scalar(chat.get("id")):
                    fields["chat_id"] = chat["id"]
        value = fields.get(name)
        return (
            str(value)
            if isinstance(value, (str, int, float)) and not isinstance(value, bool)
            else None
        )

    def route_payload(self) -> str:
        """Return the canonical first available event payload scalar."""
        if self.event_name in {
            "message",
            "edited_message",
            "channel_post",
            "edited_channel_post",
            "business_message",
            "edited_business_message",
        }:
            return self.text
        event = self.update.get(self.event_name, {}) if self.event_name else {}
        for key in ("data", "query"):
            value = self.field(key)
            if value is not None:
                return value
        if isinstance(event, dict) and _is_context_scalar(event.get("id")):
            return str(event["id"])
        for key in ("user_id", "chat_id", "invoice_payload"):
            value = self.field(key)
            if value is not None:
                return value
        return ""

    def interpolate(self, template: str) -> str:
        """Expand scalar and arbitrary nested update placeholders."""

        def resolve(path: str) -> Any:
            parts: list[str | int] = []
            for match in re.finditer(r"[A-Za-z][A-Za-z0-9_]*|\[([0-9]+)\]", path):
                token = match.group(1) or match.group(0)
                parts.append(int(token) if token.isdigit() else token)

            def walk(value: Any, remaining: list[str | int]) -> Any:
                if not remaining:
                    return value
                head, *tail = remaining
                if isinstance(head, str) and isinstance(value, dict) and head in value:
                    return walk(value[head], tail)
                if isinstance(head, int) and isinstance(value, (list, tuple)) and head < len(value):
                    return walk(value[head], tail)
                raise KeyError(path)

            candidates: list[Any] = [self.update]
            if self.event_name and isinstance(self.update.get(self.event_name), dict):
                candidates.append(self.update[self.event_name])
            for candidate in candidates:
                try:
                    value = walk(candidate, parts)
                except KeyError:
                    continue
                if isinstance(value, (str, int, float)) and not isinstance(value, bool):
                    return str(value)
                raise ValueError(f"placeholder {{{path}}} is not scalar")
            if "." not in path and "[" not in path:
                value = self.field(path)
                if value is not None:
                    return value
            raise ValueError(f"update has no value for placeholder {{{path}}}")

        def replace(match):
            return resolve(match.group(1))

        return _PLACEHOLDER.sub(replace, template)

    async def call(self, method: str, **params: Any) -> Any:
        """Call a Telegram Bot API method without blocking the event loop."""
        return await self._checkpointed_action(
            lambda: asyncio.to_thread(self.bot.api.call, method, **params)
        )

    async def _checkpointed_action(self, operation):
        """Return prior results on retry and fsync each newly completed API action."""
        state = self.bot._action_progress_context.get(None)
        if state is None or state.get("update_id") != self.update.get("update_id"):
            return await operation()
        index = state["_action_cursor"]
        state["_action_cursor"] += 1
        results = state.setdefault("_action_results", [])
        if index < len(results):
            return results[index]
        result = await operation()
        results.append(result)
        self.bot.spool.save_action_results(state["update_id"], results)
        return result

    async def send(self, text: str, *modifiers: Any, **kwargs: Any) -> Any:
        """Send text to the current chat, with canonical modifiers or compact buttons."""
        if self.chat_id is None:
            raise ValueError("update has no chat_id")
        pin_requested = any(
            isinstance(value, str) and value.lower() == "pin" for value in modifiers
        )
        pin_silent = any(
            isinstance(value, str)
            and value.lower() in {"mute", "silent", "quiet"}
            for value in modifiers
        )
        modifiers = tuple(
            value
            for value in modifiers
            if not (isinstance(value, str) and value.lower() == "pin")
        )
        button_lists = [
            value
            for value in modifiers
            if isinstance(value, (list, tuple))
            and value
            and all(isinstance(item, str) for item in value)
        ]
        if len(button_lists) > 1:
            raise ValueError("send accepts at most one compact button list")
        if button_lists:
            from .api import inline_keyboard

            kwargs.setdefault("reply_markup", inline_keyboard(*button_lists[0]))
            modifiers = tuple(
                value for value in modifiers if value is not button_lists[0]
            )
        # Shortest-syntax routes may pass a quoted compact keyboard list through
        # the keyword path (for example, ["Yes:yes", "No:no"]). Normalize it
        # here as well as the positional modifier form above so native Python
        # and DSL callers produce the same Telegram reply_markup object.
        reply_markup = kwargs.get("reply_markup")
        if isinstance(reply_markup, (list, tuple)) and reply_markup and all(
            isinstance(item, str) for item in reply_markup
        ):
            from .api import inline_keyboard

            kwargs["reply_markup"] = inline_keyboard(*reply_markup)
        if not callable(getattr(self.bot.api, "invoke", None)):
            for modifier in modifiers:
                key = str(modifier).lower()
                if key in {"html", "markdown", "markdownv2"}:
                    kwargs.setdefault(
                        "parse_mode",
                        {
                            "html": "HTML",
                            "markdown": "Markdown",
                            "markdownv2": "MarkdownV2",
                        }[key],
                    )
                elif key in {"mute", "silent", "quiet"}:
                    kwargs.setdefault("disable_notification", True)
                elif key in {"unmute", "notify"}:
                    kwargs.setdefault("disable_notification", False)
            result = await self.call(
                "sendMessage", chat_id=self.chat_id, text=text, **kwargs
            )
        else:
            result = await self.action(
                "sendMessage", self.chat_id, text, *modifiers, **kwargs
            )
        if pin_requested:
            if not isinstance(result, dict) or result.get("message_id") is None:
                raise ValueError(
                    "pin modifier requires a send method returning a message_id"
                )
            chat = result.get("chat") or {}
            await self.call(
                "pinChatMessage",
                chat_id=chat.get("id", self.chat_id),
                message_id=result["message_id"],
                disable_notification=bool(
                    kwargs.get("disable_notification", False) or pin_silent
                ),
            )
        return result

    async def reply(self, text: str, **kwargs: Any) -> Any:
        """Send a threaded reply to the triggering message when one is available."""
        try:
            return await self.reply_to_message(text, **kwargs)
        except ValueError as exc:
            if "no source message" not in str(exc):
                raise
            return await self.send(text, **kwargs)

    async def send_message(self, text: str, **kwargs: Any) -> Any:
        return await self.reply(text, **kwargs)

    async def sendMessage(self, text: str, **kwargs: Any) -> Any:
        return await self.reply(text, **kwargs)

    async def callback_query(self, text: str = "", *options: Any, **kwargs: Any) -> Any:
        """Answer the current callback query using its event-bound identifier."""
        event = self.update.get("callback_query", {})
        if not isinstance(event, dict) or not event.get("id"):
            raise ValueError("callback_query response requires a callback query update")
        if len(options) > 1:
            raise TypeError("callback_query accepts text and optional alert")
        params = {"callback_query_id": event["id"], "text": text, **kwargs}
        if options:
            if str(options[0]).lower() != "alert":
                raise ValueError("callback_query optional response mode must be alert")
            params.setdefault("show_alert", True)
        return await self.call("answerCallbackQuery", **params)

    async def inline_query(self, results: list[Any], **kwargs: Any) -> Any:
        """Answer the current inline query with its event-bound identifier."""
        event = self.update.get("inline_query", {})
        if not isinstance(event, dict) or not event.get("id"):
            raise ValueError("inline_query response requires an inline query update")
        if not isinstance(results, list) or len(results) > 50:
            raise ValueError("inline_query results must be a list containing 0–50 items")
        return await self.call(
            "answerInlineQuery", inline_query_id=event["id"], results=results, **kwargs
        )

    async def action(self, method: str, *args: Any, **kwargs: Any) -> Any:
        """Call a method using method-specific positional shorthand and modifiers."""
        if method.startswith("/"):
            return await self.api_action(method, *args, **kwargs)
        pin_requested = any(
            isinstance(value, str) and value.lower() == "pin" for value in args
        )
        if pin_requested:
            args = tuple(
                value
                for value in args
                if not (isinstance(value, str) and value.lower() == "pin")
            )
        pin_silent = any(
            isinstance(value, str) and value.lower() in {"mute", "silent", "quiet"}
            for value in args
        )
        modifiers = {
            "html",
            "markdown",
            "markdownv2",
            "mute",
            "silent",
            "quiet",
            "unmute",
            "notify",
        }
        action_args = tuple(
            value
            for value in args
            if not (isinstance(value, str) and value.lower() in modifiers)
        )
        canonical = (
            self.bot.api.canonical_method(method)
            if hasattr(self.bot.api, "canonical_method")
            else method
        )
        if (
            canonical
            in {
                "sendMessage",
                "sendPhoto",
                "sendDocument",
                "sendVideo",
                "sendAudio",
                "sendAnimation",
                "sendVoice",
                "sendLocation",
                "sendPoll",
                "sendMediaGroup",
            }
            and self.chat_id is not None
        ):
            if not args and "chat_id" not in kwargs:
                kwargs["chat_id"] = self.chat_id
            elif (
                action_args
                and "chat_id" not in kwargs
                and canonical != "sendLocation"
                and not (
                    canonical == "sendMessage"
                    and len(action_args) >= 2
                    or canonical
                    in {
                        "sendPhoto", "sendDocument", "sendVideo", "sendAudio",
                        "sendAnimation", "sendVoice",
                    }
                    and len(action_args) >= 2
                    or canonical in {"sendPoll", "sendMediaGroup"}
                    and len(action_args) >= 2
                )
            ):
                # The public short form omits chat_id; add it before API-specific values.
                args = (self.chat_id, *args)
            elif canonical == "sendLocation" and len(action_args) == 2:
                args = (self.chat_id, *args)
        result = await self._checkpointed_action(
            lambda: asyncio.to_thread(self.bot.api.invoke, method, *args, **kwargs)
        )
        if pin_requested:
            if not isinstance(result, dict) or result.get("message_id") is None:
                raise ValueError(
                    "pin modifier requires a send method returning a message_id"
                )
            chat = result.get("chat") or {}
            chat_id = chat.get("id", self.chat_id)
            await self.call(
                "pinChatMessage",
                chat_id=chat_id,
                message_id=result["message_id"],
                disable_notification=bool(
                    kwargs.get("disable_notification", False) or pin_silent
                ),
            )
        return result

    async def actions(self, *calls: Any) -> list[Any]:
        """Run action descriptors sequentially; each is (method, *args) or (method, args, kwargs)."""
        results = []
        for call in calls:
            if not isinstance(call, (tuple, list)) or not call:
                raise TypeError("each action must be a non-empty tuple/list")
            method, *args = call
            kwargs = {}
            if args and isinstance(args[-1], dict):
                kwargs = args.pop()
            results.append(await self.action(method, *args, **kwargs))
        return results

    async def api_action(self, route: str, *values: Any, **kwargs: Any) -> Any:
        """Run a canonical method-free Telegram route using native Python values."""
        api = self.bot.api
        if not hasattr(api, "method_for_route"):
            raise TypeError(
                "the configured API client does not support method-free routes"
            )
        name = route.strip().removeprefix("/").replace("_", "-")
        method = api.method_for_route(name)
        if name == "forward":
            if values:
                raise TypeError("/forward takes no positional values")
            return await self.forward(**kwargs)
        if name == "copy":
            if values:
                raise TypeError("/copy takes no positional values")
            return await self.copy(**kwargs)
        if name == "reply":
            if not values:
                raise TypeError("/reply requires text")
            return await self.reply(str(values[0]), **kwargs)
        if name == "send":
            if not values:
                raise TypeError("/send requires text")
            return await self.send(str(values[0]), *values[1:], **kwargs)
        if name in {"photo", "document", "video", "audio", "animation", "voice"}:
            if not values:
                raise TypeError(f"/{name} requires media")
            media_key = name
            # Canonical media shortcuts use caption first, then the media value.
            if len(values) == 1:
                media, caption = values[0], None
            elif len(values) == 2:
                caption, media = values
                kwargs.setdefault("caption", caption)
            else:
                raise TypeError(f"/{name} accepts media or caption, media")
            if self.chat_id is not None:
                kwargs.setdefault("chat_id", self.chat_id)
            kwargs[media_key] = media
            return await self.action(method, **kwargs)
        if name == "location":
            if len(values) != 2:
                raise TypeError("/location requires latitude, longitude")
            return await self.send_location(values[0], values[1], **kwargs)
        if name == "poll":
            if len(values) != 2:
                raise TypeError("/poll requires a question and options")
            options = values[1]
            if isinstance(options, str):
                options = [part.strip() for part in options.strip("[]").split(",")]
            if self.chat_id is None:
                raise ValueError("update has no chat_id")
            kwargs.setdefault("chat_id", self.chat_id)
            kwargs.setdefault("question", values[0])
            kwargs.setdefault("options", options)
            return await self.action(method, **kwargs)
        if name == "album":
            if len(values) != 1:
                raise TypeError("/album requires a media list")
            if self.chat_id is None:
                raise ValueError("update has no chat_id")
            kwargs.setdefault("chat_id", self.chat_id)
            kwargs.setdefault("media", values[0])
            return await self.action(method, **kwargs)
        if name == "edit":
            if len(values) not in (2, 3):
                raise TypeError(
                    "/edit requires text and an inline message ID or two message identifiers"
                )
            return await self.call(
                method,
                text=values[0],
                **_edit_target_parameters(values),
                **kwargs,
            )
        if name == "ban":
            if len(values) != 1:
                raise TypeError("/ban requires a user ID")
            if self.chat_id is not None:
                kwargs.setdefault("chat_id", self.chat_id)
            kwargs.setdefault("user_id", values[0])
            return await self.action(method, **kwargs)
        if name == "count":
            if len(values) != 1:
                raise TypeError("/count requires a chat ID")
            return await self.action(method, values[0], **kwargs)
        if name == "callback-query":
            event = self.update.get("callback_query", {})
            if not isinstance(event, dict) or not event.get("id"):
                raise ValueError(
                    "callback_query response requires a callback query update"
                )
            if len(values) > 2:
                raise TypeError("callback_query accepts text and optional alert")
            params = {"callback_query_id": event["id"], **kwargs}
            if values:
                params.setdefault("text", values[0])
            if len(values) == 2:
                params.setdefault("show_alert", str(values[1]).lower() == "alert")
            return await self.call(method, **params)
        if name == "inline-query":
            event = self.update.get("inline_query", {})
            if not isinstance(event, dict) or not event.get("id"):
                raise ValueError(
                    "inline_query response requires an inline query update"
                )
            if len(values) != 1:
                raise TypeError("inline_query requires a results list")
            return await self.call(
                method, inline_query_id=event["id"], results=values[0], **kwargs
            )

        try:
            fields = api.positional_fields(method, schema_order=True)
        except TypeError:
            if values:
                raise
            fields = ()
        parameters = dict(kwargs)
        positional = list(values)
        # In a message handler, an omitted required chat_id is filled from the
        # current update; explicit full schema-order values remain untouched.
        chat_index = fields.index("chat_id") if "chat_id" in fields else None
        definition = api._definition(method) if hasattr(api, "_definition") else None
        declared = definition.get("parameters", []) if definition else []
        required = {
            item.get("name")
            for item in declared
            if isinstance(item, dict)
            and (item.get("required") is True or item.get("optional") is False)
        }
        if (
            chat_index is not None
            and "chat_id" in required
            and self.chat_id is not None
            and "chat_id" not in parameters
            and len(positional) < len(fields)
        ):
            parameters["chat_id"] = self.chat_id
            fields = tuple(field for field in fields if field != "chat_id")
        if len(positional) > len(fields):
            raise TypeError(f"too many positional values for /{name}")
        for field, value in zip(fields, positional):
            if field in parameters:
                raise TypeError(f"{field} supplied both positionally and by name")
            parameters[field] = value
        if (
            "chat_id" in fields
            and self.chat_id is not None
            and "chat_id" not in parameters
        ):
            # If a route's required values omit chat_id, use the active chat.
            if "chat_id" in required and "chat_id" not in parameters:
                parameters["chat_id"] = self.chat_id
        return await self.action(method, **parameters)

    async def sequence(self, *calls: Any) -> list[Any]:
        """Alias for sequential canonical action descriptors."""
        return await self.actions(*calls)

    def __getattr__(self, name: str):
        # Canonical method-free routes read naturally as ctx.photo(...),
        # ctx.location(...), etc.; ordinary missing attributes still fail fast.
        if name.startswith("_"):
            raise AttributeError(name)
        try:
            self.bot.api.method_for_route(name.replace("_", "-"))
        except (AttributeError, ValueError):
            raise AttributeError(name) from None

        async def route(*values: Any, **kwargs: Any) -> Any:
            return await self.api_action(name, *values, **kwargs)

        return route

    async def send_photo(
        self, photo: Any, caption: str | None = None, **kwargs: Any
    ) -> Any:
        if self.chat_id is None:
            raise ValueError("update has no chat_id")
        if (
            isinstance(photo, str)
            and isinstance(caption, str)
            and (" " in photo and "/" not in photo)
            and ("/" in caption or caption.startswith("http"))
        ):
            photo, caption = caption, photo
        return await self.action(
            "sendPhoto",
            self.chat_id,
            photo,
            **({"caption": caption} if caption is not None else {}),
            **kwargs,
        )

    async def send_document(
        self, document: Any, caption: str | None = None, **kwargs: Any
    ) -> Any:
        if self.chat_id is None:
            raise ValueError("update has no chat_id")
        if (
            isinstance(document, str)
            and isinstance(caption, str)
            and (" " in document and "/" not in document)
            and ("/" in caption or caption.startswith("http"))
        ):
            document, caption = caption, document
        return await self.action(
            "sendDocument",
            self.chat_id,
            document,
            **({"caption": caption} if caption is not None else {}),
            **kwargs,
        )

    async def send_location(
        self, latitude: float, longitude: float, **kwargs: Any
    ) -> Any:
        if self.chat_id is None:
            raise ValueError("update has no chat_id")
        return await self.action(
            "sendLocation", self.chat_id, latitude, longitude, **kwargs
        )

    async def send_poll(self, question: str, options: list[str], **kwargs: Any) -> Any:
        if self.chat_id is None:
            raise ValueError("update has no chat_id")
        return await self.action("sendPoll", self.chat_id, question, options, **kwargs)

    async def send_media_group(self, media: list[dict[str, Any]], **kwargs: Any) -> Any:
        if self.chat_id is None:
            raise ValueError("update has no chat_id")
        return await self.action("sendMediaGroup", self.chat_id, media, **kwargs)

    async def keyboard(self, text: str, *buttons: Any, **kwargs: Any) -> Any:
        from .api import inline_keyboard

        return await self.send(text, reply_markup=inline_keyboard(*buttons), **kwargs)

    async def reply_to_message(self, text: str, **kwargs: Any) -> Any:
        message = self._source_message()
        kwargs.setdefault("reply_parameters", {"message_id": message["message_id"]})
        return await self.send(text, **kwargs)

    def _source_message(self) -> dict[str, Any]:
        event = self.update.get(self.event_name, {}) if self.event_name else {}
        message = (
            event
            if isinstance(event, dict) and "message_id" in event
            else event.get("message", {})
            if isinstance(event, dict)
            else {}
        )
        if not isinstance(message, dict) or message.get("message_id") is None:
            raise ValueError("update has no source message")
        return message

    async def forward(
        self, *, destination_chat_id: int | str | None = None, **kwargs: Any
    ) -> Any:
        message = self._source_message()
        source_chat = message.get("chat", {}).get("id")
        if source_chat is None:
            raise ValueError("update has no source chat")
        destination = (
            destination_chat_id if destination_chat_id is not None else self.chat_id
        )
        if destination is None:
            raise ValueError("update has no destination chat")
        return await self.call(
            "forwardMessage",
            chat_id=destination,
            from_chat_id=source_chat,
            message_id=message["message_id"],
            **kwargs,
        )

    async def copy(
        self, *, destination_chat_id: int | str | None = None, **kwargs: Any
    ) -> Any:
        message = self._source_message()
        source_chat = message.get("chat", {}).get("id")
        if source_chat is None:
            raise ValueError("update has no source chat")
        destination = (
            destination_chat_id if destination_chat_id is not None else self.chat_id
        )
        if destination is None:
            raise ValueError("update has no destination chat")
        return await self.call(
            "copyMessage",
            chat_id=destination,
            from_chat_id=source_chat,
            message_id=message["message_id"],
            **kwargs,
        )


class Bot:
    def __init__(
        self,
        api,
        *,
        workers: int = 9,
        queue_capacity: int = 1024,
        spool_path: str | None = None,
        dead_letter_path: str | None = None,
        max_retries: int = 5,
        webhook_secret: str | None = None,
        storage=None,
        polling_timeout: int = 25,
        polling_limit: int = 100,
        polling_offset_key: str = "telegram_polling_offset",
        dead_letter_max_bytes: int = 0,
        metrics_path: str = "/metrics",
        retry_base_seconds: float = 2.0,
        update_transform: UpdateTransform | None = None,
        update_authorizer: UpdateAuthorizer | None = None,
        update_middleware: UpdateTransform | None = None,
        transform: PolicyHook | None = None,
        before_update: PolicyHook | None = None,
        authorize: PolicyHook | None = None,
        rate: PolicyHook | None = None,
        update_rate_capacity: float = 30,
        update_rate_refill_per_second: float = 30,
        acl=None,
        lease=None,
        shared_queue=None,
        dedup_window_seconds: float = 600.0,
        shutdown_timeout: float = 10.0,
    ):
        from .queue import BoundedQueue, DeadLetterQueue, DurableSpool, Metrics

        self.api, self.workers = api, max(1, min(workers, 9))
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        self.queue = BoundedQueue(queue_capacity)
        self.spool, self.dlq = (
            DurableSpool(spool_path),
            DeadLetterQueue(dead_letter_path, dead_letter_max_bytes),
        )
        self._action_progress_context = contextvars.ContextVar(
            f"ll_py_action_progress_{id(self)}", default=None
        )
        self.max_retries, self.webhook_secret, self.metrics = (
            max_retries,
            webhook_secret,
            Metrics(),
        )
        if hasattr(self.api, "on_call"):
            previous_callback = self.api.on_call

            def observe_api_call(method, error, duration):
                self.metrics.inc("telegram_requests_total")
                if error is not None:
                    self.metrics.inc("telegram_errors_total")
                if callable(previous_callback):
                    previous_callback(method, error, duration)

            self.api.on_call = observe_api_call
        self.storage = storage
        self.polling_timeout = polling_timeout
        if (
            isinstance(polling_limit, bool)
            or not isinstance(polling_limit, int)
            or polling_limit < 0
            or polling_limit > 100
        ):
            raise ValueError("polling_limit must be between 0 and 100")
        self.polling_limit = polling_limit or 100
        self.polling_offset_key = polling_offset_key
        if (
            isinstance(retry_base_seconds, bool)
            or not isinstance(retry_base_seconds, (int, float))
            or not math.isfinite(retry_base_seconds)
        ):
            raise ValueError("retry_base_seconds must be a finite number")
        self.retry_base_seconds = retry_base_seconds if retry_base_seconds > 0 else 1.0
        if (
            not isinstance(metrics_path, str)
            or not metrics_path.startswith("/")
            or metrics_path == "/"
            or "?" in metrics_path
            or "#" in metrics_path
        ):
            raise ValueError("metrics_path must be an absolute URL path other than '/'")
        self.metrics_path = metrics_path
        self.update_transform = update_transform
        self.update_authorizer = update_authorizer
        self.update_middleware = update_middleware
        self.transform = transform if transform is not None else update_transform
        self.before_update = before_update
        self.authorize = authorize if authorize is not None else update_authorizer
        self.rate = rate
        from .security import BucketRateLimiter

        self._update_rate_limiter = BucketRateLimiter(
            update_rate_capacity, update_rate_refill_per_second
        )
        self.acl = acl
        self.lease = lease
        self.shared_queue = shared_queue
        if dedup_window_seconds <= 0:
            raise ValueError("dedup_window_seconds must be positive")
        self.dedup_window_seconds = float(dedup_window_seconds)
        self._seen_updates = {}
        self._seen_lock = __import__("threading").Lock()
        if shutdown_timeout < 0:
            raise ValueError("shutdown_timeout cannot be negative")
        self.shutdown_timeout = shutdown_timeout
        self.routes: list[tuple[str, str, Handler]] = []
        self._stop = asyncio.Event()
        self._started_at = __import__("time").monotonic()
        self._reload_hooks = []
        self._tasks: list[asyncio.Task] = []
        self._server = None
        self._runtime_mode = None
        self._poll_task = None
        self._poll_ready = False
        self._lease_task = None
        self._worker_supervisor_task = None
        self._worker_claims: dict[asyncio.Task, dict[str, Any]] = {}
        self._shared_queue_task = None
        self._lease_acquired = False
        self.scheduler = IntervalScheduler()
        self._scheduler_started = False

    def every(self, every_seconds: float, callback: Callable[[], object]):
        """Register a native Python periodic callback before runtime startup."""
        if self._scheduler_started:
            raise RuntimeError("scheduled tasks must be registered before bot start")
        self.scheduler.add(every_seconds, callback)
        return self

    @classmethod
    def from_token(
        cls,
        token: str,
        *,
        api_base="https://api.telegram.org",
        api_timeout: float = 30.0,
        tls_context=None,
        file_root: str | None = None,
        schema: dict[str, Any] | None = None,
        polling_offset_path: str | None = None,
        rate_limit_per_second: float = 30.0,
        api_retry_attempts: int = 2,
        api_retry_base: float = 0.5,
        **kwargs,
    ):
        from .api import TelegramClient

        if polling_offset_path and kwargs.get("storage") is None:
            from .storage import FileStore

            kwargs["storage"] = FileStore(polling_offset_path)
        return cls(
            TelegramClient(
                token,
                api_base=api_base,
                timeout=api_timeout,
                tls_context=tls_context,
                file_root=file_root,
                schema=schema,
                rate_limit_per_second=rate_limit_per_second,
                retry_attempts=api_retry_attempts,
                retry_base=api_retry_base,
            ),
            **kwargs,
        )

    def command(self, name: str):
        name = name.strip().removeprefix("/")

        def deco(fn):
            self.routes.append(("command", name, fn))
            return fn

        return deco

    def on_command(self, name: str):
        return self.command(name)

    def route(self, pattern: str):
        """Register an exact full-payload route, including exact slash commands."""
        if not isinstance(pattern, str) or not pattern:
            raise ValueError("route pattern must be a non-empty string")

        def deco(fn):
            self.routes.append(("route", pattern, fn))
            return fn

        return deco

    def text(self, pattern: str | None = None):
        """Register a text route; an omitted pattern matches all non-command text."""

        def deco(fn):
            self.routes.append(("text", pattern or "", fn))
            return fn

        return deco

    def on_text(self, pattern: str | None = None):
        return self.text(pattern)

    def on(self, event: str, payload: str | None = None):
        """Register a Telegram event, optionally filtered by its exact scalar payload."""
        if not event or event.startswith("event:"):
            raise ValueError("use a Telegram update event name directly")
        name = event if payload is None else f"{event}\0{payload}"

        def deco(fn):
            self.routes.append(("event", name, fn))
            return fn

        return deco

    def event(self, event: str, payload: str | None = None):
        return self.on(event, payload)

    def on_event(self, event: str, payload: str | None = None):
        return self.on(event, payload)

    def callback_query(self, payload: str | None = None):
        return self.on("callback_query", payload)

    def on_callback_query(self, payload: str | None = None):
        return self.callback_query(payload)

    def inline_query(self, payload: str | None = None):
        return self.on("inline_query", payload)

    def on_inline_query(self, payload: str | None = None):
        return self.inline_query(payload)

    def on_reload(self, fn):
        self._reload_hooks.append(fn)
        return fn

    def reload(self):
        for hook in self._reload_hooks:
            hook(self)

    def _context(self, update):
        event_name = next(
            (key for key in _EVENT_KEYS if isinstance(update.get(key), dict)), None
        )
        event = update.get(event_name, {}) if event_name else {}
        message = (
            event
            if isinstance(event, dict) and "chat" in event
            else event.get("message", {})
            if isinstance(event, dict)
            else {}
        )
        if not isinstance(message, dict):
            message = {}
        chat = message.get("chat") or {}
        text = message.get("text", "")
        if event_name == "inline_query":
            text = event.get("query", "")
        elif event_name == "callback_query":
            text = event.get("data", "")
        context = UpdateContext(self, update, text, chat.get("id"), event_name)
        if context.chat_id is None:
            context.chat_id = context.field("chat_id")
        return context

    def _handler(self, update):
        ctx = self._context(update)
        message_events = {
            "message",
            "edited_message",
            "channel_post",
            "edited_channel_post",
            "business_message",
            "edited_business_message",
        }
        for kind, pattern, fn in self.routes:
            if kind == "route" and ctx.event_name in message_events and ctx.text == pattern:
                return fn, ctx
            if kind == "command" and ctx.event_name in message_events and ctx.text.startswith("/"):
                command = ctx.text.split()[0].split("@", 1)[0][1:]
                if pattern == command:
                    return fn, ctx
            if kind == "event" and ctx.event_name:
                event, separator, expected = pattern.partition("\0")
                if event == ctx.event_name and (
                    not separator or expected == ctx.route_payload()
                ):
                    return fn, ctx
            if (
                kind == "text"
                and ctx.event_name in message_events
                and ctx.text
                and not ctx.text.startswith("/")
                and (not pattern or pattern == ctx.text)
            ):
                return fn, ctx
        return None, ctx

    async def handle(self, update: dict[str, Any]):
        fn, ctx = self._handler(update)
        if fn:
            await fn(ctx)

    async def _prepare_update(self, update: dict[str, Any]) -> dict[str, Any] | None:
        """Run policy hooks before dispatch, failing closed on errors or denial.

        Hook order is transform, before_update, authorize, then rate. The
        transform must preserve the Telegram update ID and valid envelope. Rate
        bucket state is local to this process; it is not a cluster-wide quota.
        """
        if not self.valid_update(update):
            self.metrics.inc("policy_rejected_total")
            return None
        update_id = update["update_id"]

        async def invoke(callback, value):
            result = callback(value)
            return await result if inspect.isawaitable(result) else result

        def reject(error: bool = False):
            if error:
                self.metrics.inc("policy_errors_total")
            self.metrics.inc("policy_rejected_total")
            return None

        transformed = update
        if self.transform is not None:
            try:
                candidate = copy.deepcopy(update)
                transformed = await invoke(self.transform, candidate)
                # Match policy-hook semantics: a no-result transform keeps its
                # in-place changes to the isolated candidate object.
                if transformed is None:
                    transformed = candidate
                if (
                    not self.valid_update(transformed)
                    or transformed["update_id"] != update_id
                ):
                    return reject(error=True)
            except Exception:
                return reject(error=True)

        if self.before_update is not None:
            try:
                decision = await invoke(self.before_update, copy.deepcopy(transformed))
            except Exception:
                return reject(error=True)
            try:
                if decision is None or decision is True:
                    allowed, reason, tags = True, "", []
                elif decision is False:
                    allowed, reason, tags = False, "", []
                elif isinstance(decision, dict):
                    allow_value = decision.get("allow", True)
                    allowed = allow_value is True
                    reason = str(decision.get("reason", ""))[:256]
                    raw_tags = decision.get("tags", [])
                    if not isinstance(raw_tags, (list, tuple)):
                        return reject(error=True)
                    tags = [
                        value
                        for tag in raw_tags[:16]
                        if (value := str(tag)[:64])
                    ]
                else:
                    return reject(error=True)
            except Exception:
                return reject(error=True)
            self.metrics.last_policy_tags = tags
            if not allowed:
                self.metrics.last_policy_reason = reason
                return reject()

        # Preserve the legacy transforming middleware callback. New policy
        # users should prefer before_update, whose mapping is a decision, not
        # a replacement update.
        if self.update_middleware is not None:
            try:
                mediated = await invoke(self.update_middleware, transformed)
            except Exception:
                return reject(error=True)
            if mediated is False or mediated is None:
                return reject()
            if mediated is not True:
                if (
                    not self.valid_update(mediated)
                    or mediated["update_id"] != update_id
                ):
                    return reject(error=True)
                transformed = mediated

        if self.acl is not None:
            try:
                if not self.acl.check("telegram", "telegram.receive"):
                    return reject()
            except Exception:
                # ACL and its audit sink are part of the admission boundary;
                # operational failures must never turn into implicit grants.
                return reject(error=True)

        if self.authorize is not None:
            try:
                # The explicit authorize hook mirrors the reference input
                # envelope; the legacy update_authorizer still receives update.
                authorization_input = {
                    "principal": "telegram",
                    "capability": "telegram.receive",
                    "update": copy.deepcopy(transformed),
                }
                if self.authorize is self.update_authorizer and self.authorize is not None:
                    allowed = await invoke(self.authorize, transformed)
                    accepted = bool(allowed)
                else:
                    allowed = await invoke(self.authorize, authorization_input)
                    accepted = allowed is None or allowed is True
            except Exception:
                return reject(error=True)
            if not accepted:
                return reject()

        if self.rate is not None:
            try:
                decision = await invoke(
                    self.rate, {"update": copy.deepcopy(transformed)}
                )
            except Exception:
                return reject(error=True)
            if decision is False:
                return reject()
            if decision is None or decision is True:
                allowed, bucket, cost = True, "", 1
            elif isinstance(decision, dict):
                allowed = decision.get("allow", True) is True
                bucket = decision.get("bucket", "")
                cost = decision.get("cost", 1)
                if (
                    not isinstance(bucket, str)
                    or len(bucket) > 256
                    or isinstance(cost, bool)
                    or not isinstance(cost, int)
                    or cost < 1
                ):
                    return reject(error=True)
            else:
                return reject(error=True)
            if not allowed:
                return reject()
            if not self._update_rate_limiter.consume(bucket, cost):
                return reject()
        return transformed

    async def start(
        self,
        *,
        mode="polling",
        host="127.0.0.1",
        port=8080,
        webhook_path="/telegram/webhook",
        tls=None,
    ):
        """Start workers and transport without blocking the current event loop."""
        if self._tasks:
            return self
        if mode not in {"polling", "webhook"}:
            raise ValueError("mode must be 'polling' or 'webhook'")
        self._stop.clear()
        self._runtime_mode = mode
        try:
            self.spool.validate_writable()
            if mode == "polling":
                self._initial_poll_offset = self._load_polling_offset()
            self._tasks = [
                asyncio.create_task(self._supervised_worker())
                for _ in range(self.workers)
            ]
            self._worker_supervisor_task = asyncio.create_task(
                self._supervise_workers()
            )
            if self.shared_queue is not None:
                self.shared_queue.reset_delivered()
                self._shared_queue_task = asyncio.create_task(
                    self._drain_shared_queue()
                )
            # Drain the durable backlog before accepting fresh transport updates.
            # Blocking admission keeps the memory bound while allowing the worker
            # pool to progressively make room for every recovered record.
            for item in self.spool.replay():
                await asyncio.to_thread(self.queue.put, item, True)
            if mode == "webhook":
                from .server import WebhookServer

                self._server = await WebhookServer(
                    self, host, port, webhook_path, tls=tls
                ).start()
            else:
                self._poll_task = asyncio.create_task(self._poll())
            self.scheduler.start()
            self._scheduler_started = True
            if mode == "polling":
                # Let the poll task reach its lease gate before start returns,
                # without making startup wait for ownership to become available.
                await asyncio.sleep(0)
        except BaseException:
            self._stop.set()
            await self.scheduler.stop()
            self._scheduler_started = False
            if self._worker_supervisor_task:
                self._worker_supervisor_task.cancel()
                await asyncio.gather(
                    self._worker_supervisor_task, return_exceptions=True
                )
                self._worker_supervisor_task = None
            if self._poll_task:
                self._poll_task.cancel()
            if self._server:
                await asyncio.to_thread(self._server.shutdown)
            for task in self._tasks:
                task.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)
            if self._poll_task:
                await asyncio.gather(self._poll_task, return_exceptions=True)
            if self._shared_queue_task:
                self._shared_queue_task.cancel()
                await asyncio.gather(self._shared_queue_task, return_exceptions=True)
            if self._lease_task:
                self._lease_task.cancel()
                await asyncio.gather(self._lease_task, return_exceptions=True)
            self._tasks = []
            self._worker_claims.clear()
            self._poll_task = None
            self._lease_task = None
            self._shared_queue_task = None
            self._server = None
            self._worker_supervisor_task = None
            self._runtime_mode = None
            if self._lease_acquired:
                self.lease.release()
                self._lease_acquired = False
            raise
        return self

    def stop(self):
        self._stop.set()

    async def shutdown(self):
        """Stop transports and workers, then release runtime resources.

        Use this after ``await start()`` in library-managed event loops. The
        synchronous ``stop()`` method remains suitable for signal callbacks.
        """
        self.stop()
        await self._shutdown_runtime()

    async def _shutdown_runtime(self):
        await self.scheduler.stop()
        self._scheduler_started = False
        if self._worker_supervisor_task:
            supervisor, self._worker_supervisor_task = self._worker_supervisor_task, None
            supervisor.cancel()
            await asyncio.gather(supervisor, return_exceptions=True)
        if self._server:
            server, self._server = self._server, None
            await asyncio.to_thread(server.shutdown)
        if self._shared_queue_task:
            shared_task, self._shared_queue_task = self._shared_queue_task, None
            shared_task.cancel()
            await asyncio.gather(shared_task, return_exceptions=True)
        if self._poll_task:
            poll_task, self._poll_task = self._poll_task, None
            poll_task.cancel()
            await asyncio.gather(poll_task, return_exceptions=True)
        if self._lease_task:
            lease_task, self._lease_task = self._lease_task, None
            lease_task.cancel()
            await asyncio.gather(lease_task, return_exceptions=True)
        if self._tasks:
            tasks, self._tasks = self._tasks, []
            try:
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True),
                    timeout=self.shutdown_timeout,
                )
            except asyncio.TimeoutError:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        if self._lease_acquired:
            self.lease.release()
            self._lease_acquired = False
        self._runtime_mode = None

    async def _supervised_worker(self):
        task = asyncio.current_task()
        try:
            await self._worker()
        finally:
            item = self._worker_claims.pop(task, None)
            if item is not None:
                self.queue.put_back(item, from_inflight=True)

    async def _supervise_workers(self):
        delay = 0.05
        while not self._stop.is_set():
            workers = tuple(self._tasks)
            if not workers:
                return
            done, _ = await asyncio.wait(
                workers, timeout=0.25, return_when=asyncio.FIRST_COMPLETED
            )
            if self._stop.is_set():
                return
            if not done:
                continue
            for index, task in enumerate(tuple(self._tasks)):
                if not task.done() or self._stop.is_set():
                    continue
                try:
                    error = task.exception()
                except asyncio.CancelledError:
                    error = RuntimeError("worker task was cancelled unexpectedly")
                if error is None:
                    _LOG.error("worker task exited unexpectedly; restarting slot")
                else:
                    _LOG.error(
                        "worker task failed unexpectedly; restarting slot",
                        exc_info=(type(error), error, error.__traceback__),
                    )
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                    return
                except asyncio.TimeoutError:
                    pass
                if self._stop.is_set():
                    return
                replacement = asyncio.create_task(self._supervised_worker())
                self._tasks[index] = replacement
                self.metrics.inc("worker_restarts_total")
                await asyncio.sleep(0)
                delay = min(delay * 2, 30.0) if replacement.done() else 0.05

    async def _drain_shared_queue(self):
        while not self._stop.is_set():
            try:
                await asyncio.to_thread(self.shared_queue.drain_owned, self.queue)
            except Exception:
                self.metrics.inc("shared_queue_errors_total")
            await asyncio.sleep(0.5)

    async def _lease_heartbeat(self):
        ttl = getattr(
            self.lease,
            "ttl",
            getattr(getattr(self.lease, "backend", None), "ttl", 15.0),
        )
        try:
            ttl = float(ttl)
        except (TypeError, ValueError):
            ttl = 15.0
        interval = max(0.001, min(ttl / 3, 5.0))
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=interval)
                return
            except asyncio.TimeoutError:
                pass
            try:
                renewed = await asyncio.to_thread(self.lease.renew)
            except Exception:
                renewed = False
            if not renewed:
                self.metrics.inc("lease_lost_total")
                self.stop()
                return

    def run(
        self,
        *,
        mode="polling",
        host="127.0.0.1",
        port=8080,
        webhook_path="/telegram/webhook",
        tls=None,
    ):
        asyncio.run(self._run(mode, host, port, webhook_path, tls))

    async def _run(self, mode, host, port, webhook_path, tls):
        loop = asyncio.get_running_loop()
        installed = []
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop)
                installed.append(sig)
            except (NotImplementedError, RuntimeError, ValueError):
                pass
        try:
            await self.start(
                mode=mode, host=host, port=port, webhook_path=webhook_path, tls=tls
            )
            await self._stop.wait()
        finally:
            await self._shutdown_runtime()
            for sig in installed:
                loop.remove_signal_handler(sig)

    def _worker_task_done(self):
        self._worker_claims.pop(asyncio.current_task(), None)
        self.queue.task_done()

    def _worker_put_back(self, item):
        self._worker_claims.pop(asyncio.current_task(), None)
        self.queue.put_back(item, from_inflight=True)

    async def _worker(self):
        while True:
            if self._stop.is_set() and len(self.queue) == 0:
                return
            item = await asyncio.to_thread(self.queue.get, 1.0, track_inflight=True)
            if not item:
                continue
            current_task = asyncio.current_task()
            if current_task is not None:
                self._worker_claims[current_task] = item
            item.setdefault("_action_results", [])
            item["_action_cursor"] = 0
            if item.get("_dead_lettered"):
                try:
                    self._acknowledge_update(item["update_id"])
                    self.metrics.inc("updates_dead_lettered_total")
                    self._worker_task_done()
                except Exception:
                    self.metrics.inc("spool_ack_errors_total")
                    self._worker_put_back(item)
                    if self._stop.is_set():
                        return
                    await asyncio.sleep(1.0)
                continue
            try:
                if item.get("_policy_prepared"):
                    update = item["update"]
                else:
                    update = await self._prepare_update(item["update"])
                    if update is None:
                        self._acknowledge_update(item["update_id"])
                        self.metrics.inc("updates_rejected_total")
                        self._worker_task_done()
                        continue
                    item["update"] = update
                    item["_policy_prepared"] = True
                token = self._action_progress_context.set(item)
                try:
                    await self.handle(update)
                finally:
                    self._action_progress_context.reset(token)
                self._acknowledge_update(item["update_id"])
                self.metrics.inc("updates_processed_total")
                self.metrics.inc("queue_processed_total")
                self._worker_task_done()
            except asyncio.CancelledError:
                # Cancellation may arrive while a handler is awaiting an API call.
                # Return the item to the queue before allowing shutdown to finish.
                self._worker_put_back(item)
                raise
            except Exception as exc:
                self.metrics.inc("queue_failed_total")
                item["retries"] = item.get("retries", 0) + 1
                if item["retries"] > self.max_retries:
                    try:
                        # Preserve the DLQ copy before removing the durable pending record.
                        self.dlq.append({**item, "error": str(exc)})
                    except Exception:
                        self.metrics.inc("dead_letter_write_errors_total")
                        if self._stop.is_set():
                            self._worker_put_back(item)
                            return
                        try:
                            await asyncio.sleep(1.0)
                        except asyncio.CancelledError:
                            self._worker_put_back(item)
                            raise
                        self._worker_put_back(item)
                        self.metrics.inc("updates_retried_total")
                        self.metrics.inc("queue_retried_total")
                        if self._stop.is_set():
                            return
                        continue
                    while True:
                        try:
                            self._acknowledge_update(item["update_id"])
                            self.metrics.inc("updates_dead_lettered_total")
                            self.metrics.inc("dead_letters_total")
                            self._worker_task_done()
                            break
                        except Exception:
                            self.metrics.inc("spool_ack_errors_total")
                            if self._stop.is_set():
                                item["_dead_lettered"] = True
                                self._worker_put_back(item)
                                return
                            await asyncio.sleep(1.0)
                else:
                    # Avoid a hot retry loop when application dependencies are failing.
                    attempt = min(item["retries"], 6)
                    try:
                        await asyncio.sleep(self.retry_base_seconds * (2 ** (attempt - 1)))
                    except asyncio.CancelledError:
                        self._worker_put_back(item)
                        raise
                    self._worker_put_back(item)
                    self.metrics.inc("updates_retried_total")
                    self.metrics.inc("queue_retried_total")
                    if self._stop.is_set():
                        return

    def _load_polling_offset(self) -> int:
        offset = 0
        if self.storage is not None:
            saved_offset = self.storage.get(self.polling_offset_key)
            if saved_offset is not None:
                if isinstance(saved_offset, bool) or not isinstance(saved_offset, (int, str)):
                    raise ValueError("stored Telegram polling offset must be an integer")
                try:
                    offset = int(saved_offset)
                except (TypeError, ValueError) as exc:
                    raise ValueError("stored Telegram polling offset is invalid") from exc
                if offset < 0 or (isinstance(saved_offset, str) and str(offset) != saved_offset):
                    raise ValueError("stored Telegram polling offset is invalid")
        return offset

    async def _poll(self):
        offset = getattr(self, "_initial_poll_offset", 0)
        self._poll_ready = False
        if self.lease is not None:
            error_backoff = 1.0
            while not self._stop.is_set():
                acquire_task = asyncio.create_task(asyncio.to_thread(self.lease.acquire))
                raised = False
                try:
                    acquired = await asyncio.shield(acquire_task)
                except asyncio.CancelledError:
                    # to_thread cancellation does not stop the underlying call;
                    # join it and release a late success before shutdown proceeds.
                    acquired = await acquire_task
                    if acquired:
                        await asyncio.to_thread(self.lease.release)
                    raise
                except Exception:
                    acquired = False
                    raised = True
                if acquired:
                    self._lease_acquired = True
                    self._lease_task = asyncio.create_task(self._lease_heartbeat())
                    break
                delay = error_backoff if raised else 1.0
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
                if raised:
                    error_backoff = min(error_backoff * 2, 30.0)
            if self._stop.is_set():
                return
        backoff = min(max(self.retry_base_seconds, 0.05), 30.0)
        while not self._stop.is_set():
            try:
                await asyncio.to_thread(
                    self.api.deleteWebhook, drop_pending_updates=False
                )
                break
            except Exception:
                # Do not start polling while Telegram may still have a webhook
                # configured; keep retrying, but allow shutdown to interrupt backoff.
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, 30.0)
        if self._stop.is_set():
            return
        backoff = min(max(self.retry_base_seconds, 0.05), 30.0)
        while not self._stop.is_set():
            try:
                self.metrics.inc("polling_requests_total")
                updates = await asyncio.to_thread(
                    self.api.getUpdates,
                    offset=offset,
                    timeout=self.polling_timeout,
                    limit=self.polling_limit,
                )
                if self._stop.is_set():
                    return
                self.metrics.inc("polling_success_total")
                self._poll_ready = True
                backoff = min(max(self.retry_base_seconds, 0.05), 30.0)
                for update in updates or []:
                    # Telegram offsets acknowledge every lower update_id. Never move
                    # past a malformed/rejected update; doing so would lose it.
                    if not self.valid_update(update):
                        self.metrics.inc("updates_rejected_total")
                        await asyncio.sleep(0.1)
                        break
                    if not self.admit(update):
                        await asyncio.sleep(0.1)
                        break
                    offset = max(offset, update["update_id"] + 1)
                    if self.storage is not None and (
                        self.spool.path is not None or self.shared_queue is not None
                    ):
                        self.storage.set(self.polling_offset_key, offset)
            except Exception:
                self._poll_ready = False
                self.metrics.inc("polling_errors_total")
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, 30.0)

    @staticmethod
    def valid_update(update: Any) -> bool:
        """Return whether an object has the expected Telegram update envelope."""
        if not isinstance(update, dict):
            return False
        update_id = update.get("update_id")
        if (
            isinstance(update_id, bool)
            or not isinstance(update_id, int)
            or update_id <= 0
            or update_id > 9_223_372_036_854_775_807
        ):
            return False
        # Future Telegram event fields must not be rejected merely because this
        # runtime has not yet added a route/context helper for them.
        return True

    def admit(
        self, update: dict[str, Any], *, return_status: bool = False
    ) -> bool | tuple[bool, bool]:
        """Admit a Telegram update only when its envelope is well-formed."""
        def result(accepted: bool, duplicate: bool = False):
            return (accepted, duplicate) if return_status else accepted

        if not self.valid_update(update):
            return result(False)
        update_id = update["update_id"]
        now = __import__("time").monotonic()
        with self._seen_lock:
            expired = sum(
                now - at > self.dedup_window_seconds
                for at in self._seen_updates.values()
            )
            self._seen_updates = {
                key: at for key, at in self._seen_updates.items()
                if now - at <= self.dedup_window_seconds
            }
            if expired:
                self.metrics.inc("dedup_evictions_total", expired)
            if update_id in self._seen_updates:
                self.metrics.inc("updates_duplicate_total")
                return result(True, duplicate=True)
            self._seen_updates[update_id] = now
            while len(self._seen_updates) > max(1024, self.queue.capacity * 4):
                self._seen_updates.pop(next(iter(self._seen_updates)))
                self.metrics.inc("dedup_evictions_total")
            item = {"update_id": update_id, "update": update, "retries": 0}
            try:
                if self.shared_queue is not None:
                    accepted = self.shared_queue.enqueue(item)
                else:
                    # Serialize reservation and admission so concurrent duplicate
                    # requests cannot be acknowledged before the first commit.
                    self.spool.append(item)
                    accepted = self.queue.put(item)
                    if not accepted:
                        try:
                            self.spool.acknowledge(update_id)
                        except Exception:
                            # A failed rollback leaves a durable record; keep it
                            # runnable in memory and report it as accepted.
                            self.queue.put_back(item)
                            accepted = True
                if not accepted:
                    self._seen_updates.pop(update_id, None)
                    self.metrics.inc("updates_rejected_total")
                    self.metrics.inc("queue_rejected_total")
                    return result(False)
            except Exception:
                self._seen_updates.pop(update_id, None)
                self.metrics.inc("updates_rejected_total")
                self.metrics.inc("queue_rejected_total")
                return result(False)
            self.metrics.inc("updates_admitted_total")
            self.metrics.inc("queue_enqueued_total")
            return result(True)

    def _acknowledge_update(self, update_id: int) -> None:
        self.spool.acknowledge(update_id)
        if self.shared_queue is not None:
            self.shared_queue.acknowledge(update_id)
