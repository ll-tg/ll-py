import asyncio
import importlib
import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
from unittest.mock import patch
from pathlib import Path

from ll_py.api import TelegramAPIError, TelegramClient, _validate_multipart_sizes, media_group, poll_options
from ll_py.bot import Bot
from ll_py.schema_validation import normalize_aliases
from ll_py.shortest import BUILTIN_SCHEMA, ShortestSyntaxError, canonical_route_map, parse, register
from ll_py.security import ACL, AuditLog, BucketRateLimiter
from ll_py.scheduler import IntervalScheduler
from ll_py.coordination import LeaseCoordinator
from ll_py.queue import (
    BoundedQueue,
    DeadLetterQueue,
    FileSharedQueueBackend,
    SharedQueueCoordinator,
)


SCHEMA = {
    "version": "test",
    "methods": {
        "sendMessage": {"name": "sendMessage", "fields": [
            {"name": "chat_id", "required": True, "types": ["Integer"]},
            {"name": "text", "required": True, "types": ["String"]},
        ]},
        "sendPhoto": {"name": "sendPhoto", "fields": [
            {"name": "chat_id", "required": True, "types": ["Integer"]},
            {"name": "photo", "required": True, "types": ["String", "InputFile"]},
            {"name": "caption", "required": False, "types": ["String"]},
        ]},
        "answerCallbackQuery": {"name": "answerCallbackQuery", "fields": [
            {"name": "callback_query_id", "required": True, "types": ["String"]},
            {"name": "text", "required": False, "types": ["String"]},
            {"name": "show_alert", "required": False, "types": ["Boolean"]},
        ]},
        "answerInlineQuery": {"name": "answerInlineQuery", "fields": [
            {"name": "inline_query_id", "required": True, "types": ["String"]},
            {"name": "results", "required": True, "types": ["Array of InlineQueryResult"]},
        ]},
        "pinChatMessage": {"name": "pinChatMessage", "fields": [
            {"name": "chat_id", "required": True, "types": ["Integer"]},
            {"name": "message_id", "required": True, "types": ["Integer"]},
        ]},
        "getUpdates": {"name": "getUpdates", "fields": []},
        "deleteWebhook": {"name": "deleteWebhook", "fields": []},
        "editMessageText": {"name": "editMessageText", "fields": [
            {"name": "text", "required": True, "types": ["String"]},
            {"name": "chat_id", "required": False, "types": ["Integer", "String"]},
            {"name": "message_id", "required": False, "types": ["Integer"]},
            {"name": "inline_message_id", "required": False, "types": ["String"]},
        ]},
        "sendPoll": {"name": "sendPoll", "fields": [
            {"name": "chat_id", "required": True, "types": ["Integer"]},
            {"name": "question", "required": True, "types": ["String"]},
            {"name": "options", "required": True, "types": ["Array of String"]},
            {"name": "question_parse_mode", "required": False, "types": ["String"]},
            {"name": "disable_notification", "required": False, "types": ["Boolean"]},
        ]},
        "sendMediaGroup": {"name": "sendMediaGroup", "fields": [
            {"name": "chat_id", "required": True, "types": ["Integer"]},
            {"name": "media", "required": True, "types": ["Array of InputMedia"]},
        ]},
    },
    "types": {"InlineQueryResult": {"fields": []}},
}


class FakeAPI:
    schema = SCHEMA

    def __init__(self):
        self.calls = []

    def method_for_route(self, route):
        return {"send": "sendMessage", "updates": "getUpdates", "off": "deleteWebhook", "edit": "editMessageText"}[route]

    def canonical_method(self, method):
        return method

    def call(self, method, **params):
        self.calls.append((method, params))
        if method == "sendMessage":
            return {"message_id": 7, "chat": {"id": params["chat_id"]}}
        return True


class LeaseProbe:
    def __init__(self, acquired=True):
        self.acquired = acquired
        self.acquire_calls = 0
        self.release_calls = 0

    def acquire(self):
        self.acquire_calls += 1
        return self.acquired

    def release(self):
        self.release_calls += 1


class PythonParityTests(unittest.TestCase):
    def test_multipart_attachment_limits_match_telegram_method_semantics(self):
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            photo = Path(directory) / "photo"
            document = Path(directory) / "document"
            photo.write_bytes(b"x")
            document.write_bytes(b"x")
            _validate_multipart_sizes("sendPhoto", {"photo": photo})
            _validate_multipart_sizes("sendDocument", {"document": document})

            # Sparse files exercise the boundaries without allocating large buffers.
            with photo.open("wb") as handle:
                handle.truncate(10 * 1024 * 1024 + 1)
            with self.assertRaisesRegex(ValueError, "sendPhoto.*10 MiB"):
                _validate_multipart_sizes("sendPhoto", {"photo": photo})
            with document.open("wb") as handle:
                handle.truncate(50 * 1024 * 1024 + 1)
            with self.assertRaisesRegex(ValueError, "sendDocument.*50 MiB"):
                _validate_multipart_sizes("sendDocument", {"document": document})

    def test_upload_reads_are_anchored_and_symlink_paths_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory)
            original = root / "photo.jpg"
            original.write_bytes(b"original bytes")
            client = TelegramClient("test-token", schema=SCHEMA, file_root=directory)

            uploaded = client._safe_upload_path("photo.jpg")
            original.unlink()
            original.write_bytes(b"replacement bytes")
            body, _ = client._multipart({}, {"photo": uploaded})
            self.assertIn(b"original bytes", body)
            self.assertNotIn(b"replacement bytes", body)

            secret = Path(outside) / "secret.txt"
            secret.write_text("outside", encoding="utf-8")
            (root / "outside-link").symlink_to(secret)
            (root / "nested-link").symlink_to(outside, target_is_directory=True)
            for path in ("outside-link", "nested-link/secret.txt"):
                with self.subTest(path=path), self.assertRaisesRegex(ValueError, "symlink"):
                    client._safe_upload_path(path)

    def test_telegram_response_body_is_bounded(self):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length", "0")))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b" " * (8 * 1024 * 1024 + 1))

            def log_message(self, *_args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            client = TelegramClient(
                "test-token", api_base=f"http://127.0.0.1:{server.server_port}",
                schema=SCHEMA, rate_limit_per_second=0,
            )
            with self.assertRaisesRegex(TelegramAPIError, "exceeds the 8 MiB"):
                client.call("sendMessage", chat_id=4, text="bounded")
        finally:
            server.shutdown()
            thread.join(2)
            server.server_close()

    def test_api_get_form_checked_calls_and_structured_errors(self):
        received = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                received.append(("GET", urlparse(self.path).path, parse_qs(urlparse(self.path).query)))
                payload = json.dumps({"ok": True, "result": {"ok": 1}}).encode()
                self.send_response(200)
                self.end_headers()
                self.wfile.write(payload)

            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                fields = parse_qs(body.decode())
                received.append(("POST", self.headers.get("Content-Type"), fields))
                if fields.get("text") == ["error"]:
                    payload = json.dumps({
                        "ok": False,
                        "error_code": 429,
                        "description": "slow down",
                        "parameters": {"retry_after": 3, "migrate_to_chat_id": 8},
                    }).encode()
                    self.send_response(429)
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                payload = json.dumps({"ok": True, "result": True}).encode()
                self.send_response(200)
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *_args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            client = TelegramClient(
                "secret-token", api_base=f"http://127.0.0.1:{server.server_port}",
                schema=SCHEMA, rate_limit_per_second=0,
            )
            self.assertEqual(
                client.call_get_checked("sendMessage", chat_id=4, text="get"),
                {"ok": 1},
            )
            self.assertTrue(client.call_form_checked("sendMessage", chat_id=4, text="hi & bye"))
            self.assertEqual(received[0][0], "GET")
            self.assertEqual(received[0][2], {"chat_id": ["4"], "text": ["get"]})
            self.assertEqual(received[1][0], "POST")
            self.assertIn("application/x-www-form-urlencoded", received[1][1])
            self.assertEqual(received[1][2]["text"], ["hi & bye"])
            with self.assertRaises(Exception) as caught:
                client.call("sendMessage", chat_id=4, text="error")
            self.assertEqual(caught.exception.error_code, 429)
            self.assertEqual(caught.exception.description, "slow down")
            self.assertEqual(caught.exception.retry_after, 3)
            self.assertEqual(caught.exception.migrate_to_chat_id, 8)
            with self.assertRaises(ValueError):
                client.call_checked("notAMethod")
        finally:
            server.shutdown()
            thread.join(2)
            server.server_close()

    def test_optional_python_dependency_uses_standard_import_and_async_thread(self):
        from examples.requests_support import fetch_status

        response = unittest.mock.Mock(status_code=204)
        response.raise_for_status.return_value = None
        with patch("examples.requests_support.requests.get", return_value=response) as get:
            self.assertEqual(asyncio.run(fetch_status("https://example.test/")), 204)
        get.assert_called_once_with("https://example.test/", timeout=5)

    def test_telegram_compatibility_aliases_normalize_recursively(self):
        self.assertEqual(
            normalize_aliases(
                {
                    "reply_markup": {
                        "keyboard": [[
                            {
                                "request_user": {
                                    "request_id": 7,
                                    "user_is_bot": False,
                                }
                            }
                        ]]
                    },
                    "media": [
                        {"type": "KeyboardButtonRequestUser"},
                        {"type": "photo"},
                    ],
                }
            ),
            {
                "reply_markup": {
                    "keyboard": [[
                        {
                            "request_users": {
                                "request_id": 7,
                                "user_is_bot": False,
                            }
                        }
                    ]]
                },
                "media": [
                    {"type": "KeyboardButtonRequestUsers"},
                    {"type": "photo"},
                ],
            },
        )
        with self.assertRaisesRegex(
            ValueError, "duplicate values for aliased field request_users"
        ):
            normalize_aliases(
                {
                    "request_user": {"request_id": 1},
                    "request_users": {"request_id": 2},
                }
            )

    def test_shortest_routes_and_context_placeholders_parse(self):
        program = parse('/start "Hello {chat_id}"\ntext "Echo {text}"', schema=SCHEMA)
        self.assertEqual([route.pattern for route in program.routes], ["/start", "text"])
        self.assertEqual(program.routes[0].values, ("Hello {chat_id}",))

    def test_every_bundled_method_free_api_route_resolves(self):
        methods = BUILTIN_SCHEMA["methods"]
        routes = canonical_route_map(BUILTIN_SCHEMA)
        expected_method_count = len(methods) - 2  # event answers are direct event forms
        self.assertEqual(len(routes), expected_method_count)
        client = TelegramClient("test-token", schema=BUILTIN_SCHEMA)
        for route, method in routes.items():
            with self.subTest(route=route):
                self.assertEqual(client.method_for_route(route), method)

    def test_checked_in_raw_shortest_examples_parse(self):
        examples = Path(__file__).resolve().parents[1] / "examples"
        for name in (
            "shortest-syntax-bot.py",
            "shortest_dsl_bot.py",
            "shortest_features_bot.py",
        ):
            with self.subTest(example=name):
                program = parse((examples / name).read_text(encoding="utf-8"))
                self.assertGreater(len(program.routes), 0)

    def test_shortest_pipe_in_quoted_values_is_not_a_media_sequence(self):
        program = parse(
            'text "left | right"\n/send "Choose | continue"\n'
            '/welcome "Welcome | hello" | photo:https://example.com/a.jpg',
            schema=SCHEMA,
        )
        self.assertEqual(program.routes[0].kind, "inline")
        self.assertEqual(program.routes[0].values, ("left | right",))
        self.assertEqual(program.routes[1].kind, "api")
        self.assertEqual(program.routes[1].values, ("Choose | continue",))
        self.assertEqual(program.routes[2].kind, "sequence")
        self.assertEqual(program.routes[2].values[0], "Welcome | hello")

    def test_nested_update_placeholders_support_objects_and_arrays(self):
        api = FakeAPI()
        bot = Bot(api)
        asyncio.run(
            bot.handle(
                {
                    "update_id": 1,
                    "message": {
                        "message_id": 8,
                        "chat": {"id": 4, "title": "Nested"},
                        "entities": [{"type": "bot_command"}],
                        "text": "/start",
                    },
                }
            )
        )
        ctx = bot._context(
            {
                "update_id": 1,
                "message": {
                    "chat": {"id": 4, "title": "Nested"},
                    "entities": [{"type": "bot_command"}],
                },
            }
        )
        self.assertEqual(ctx.interpolate("{message.chat.title}/{message.entities[0].type}"), "Nested/bot_command")
        with self.assertRaises(ValueError):
            ctx.interpolate("{message.entities[1].type}")

    def test_shortest_api_routes_use_method_free_forms(self):
        program = parse('/send "Choose" [Yes:yes, No:no]\n/updates\n/off', schema=SCHEMA)
        self.assertEqual([route.target for route in program.routes], ["sendMessage", "getUpdates", "deleteWebhook"])

    def test_shortest_send_accepts_json_reply_markup(self):
        markup = {"inline_keyboard": [[{"text": "Open", "callback_data": "open"}]]}
        program = parse('/send "Choose" {"inline_keyboard":[[{"text":"Open","callback_data":"open"}]]}', schema=SCHEMA)
        api = FakeAPI()
        bot = Bot(api)
        register(bot, program, source_dir=".")
        asyncio.run(bot.handle({"update_id": 1, "message": {"message_id": 8, "chat": {"id": 4}, "text": "/send"}}))
        self.assertEqual(api.calls[0][0], "sendMessage")
        self.assertEqual(api.calls[0][1]["reply_markup"], markup)

    def test_shortest_quoted_keyboard_and_native_keyword_keyboard_are_normalized(self):
        expected = {
            "inline_keyboard": [[
                {"text": "Yes", "callback_data": "yes"},
                {"text": "No", "callback_data": "no"},
            ]]
        }
        program = parse('/send "Choose" ["Yes:yes", "No:no"]', schema=SCHEMA)
        api = FakeAPI()
        bot = Bot(api)
        register(bot, program, source_dir=".")
        asyncio.run(bot.handle({
            "update_id": 1,
            "message": {"message_id": 8, "chat": {"id": 4}, "text": "/send"},
        }))
        self.assertEqual(api.calls[0][1]["reply_markup"], expected)

        api = FakeAPI()
        bot = Bot(api)
        ctx = bot._context({
            "update_id": 2,
            "message": {"message_id": 9, "chat": {"id": 4}, "text": "hello"},
        })
        asyncio.run(ctx.send("Choose", reply_markup=["Yes:yes", "No:no"]))
        self.assertEqual(api.calls[0][1]["reply_markup"], expected)

    def test_shortest_send_keyboard_quotes_components_independently(self):
        program = parse(
            '/send "Choose" ["Needs : help":yes, Yes:"callback, value"]',
            schema=SCHEMA,
        )
        api = FakeAPI()
        bot = Bot(api)
        register(bot, program, source_dir=".")
        asyncio.run(
            bot.handle(
                {
                    "update_id": 1,
                    "message": {
                        "message_id": 8,
                        "chat": {"id": 4},
                        "text": "/send",
                    },
                }
            )
        )
        self.assertEqual(
            api.calls[0][1]["reply_markup"],
            {
                "inline_keyboard": [[
                    {"text": "Needs : help", "callback_data": "yes"},
                    {"text": "Yes", "callback_data": "callback, value"},
                ]]
            },
        )

    def test_shortest_send_keyboard_requires_quoting_component_whitespace(self):
        invalid = (
            '/send "Choose" [Needs space:yes]',
            '/send "Choose" [Yes:has spaces]',
            '/send "Choose" ["Label":""]',
        )
        for source in invalid:
            with self.subTest(source=source), self.assertRaises(ShortestSyntaxError):
                parse(source, schema=SCHEMA)

    def test_shortest_send_preserves_json_entities_array(self):
        entity = {"type": "bold", "offset": 0, "length": 5}
        program = parse(
            '/send "Hello" [{"type":"bold","offset":0,"length":5}]',
            schema=SCHEMA,
        )
        api = FakeAPI()
        bot = Bot(api)
        register(bot, program, source_dir=".")
        asyncio.run(
            bot.handle(
                {
                    "update_id": 2,
                    "message": {
                        "message_id": 9,
                        "chat": {"id": 4},
                        "text": "/send",
                    },
                }
            )
        )
        self.assertEqual(
            api.calls[0],
            ("sendMessage", {"chat_id": 4, "text": "Hello", "entities": [entity]}),
        )

    def test_shortest_edit_supports_inline_and_flexible_chat_message_targets(self):
        cases = [
            ('/edit "Updated" inline-message-id', {"inline_message_id": "inline-message-id"}),
            ('/edit "Updated" @mychannel 7', {"chat_id": "@mychannel", "message_id": 7}),
            ('/edit "Updated" 7 @mychannel', {"chat_id": "@mychannel", "message_id": 7}),
            ('/edit "Updated" 12345 7', {"chat_id": 12345, "message_id": 7}),
            ('/edit "Updated" 7 12345', {"chat_id": 12345, "message_id": 7}),
            ('/edit "Updated" {chat_id} {message_id}', {"chat_id": "4", "message_id": "9"}),
            ('/edit "Updated" {message_id} {chat_id}', {"chat_id": "4", "message_id": "9"}),
        ]
        for source, target in cases:
            with self.subTest(source=source):
                program = parse(source, schema=SCHEMA)
                api = FakeAPI()
                bot = Bot(api)
                register(bot, program, source_dir=".")
                asyncio.run(bot.handle({
                    "update_id": 31,
                    "message": {"message_id": 9, "chat": {"id": 4}, "text": "/edit"},
                }))
                self.assertEqual(api.calls, [(
                    "editMessageText", {"text": "Updated", **target}
                )])

    def test_shortest_poll_and_album_bind_current_chat_without_positional_collision(self):
        class RecordingTelegramClient(TelegramClient):
            def __init__(self):
                super().__init__("test-token", schema=SCHEMA)
                self.calls = []

            def call(self, name, **params):
                self.calls.append((name, params))
                return True

        cases = [
            (
                '/poll "Tea?" ["Yes", "No"] MarkdownV2 mute',
                "sendPoll",
                {
                    "chat_id": 4,
                    "question": "Tea?",
                    "options": ["Yes", "No"],
                    "question_parse_mode": "MarkdownV2",
                    "disable_notification": True,
                },
            ),
            (
                '/poll "Tea?" [1, 2]',
                "sendPoll",
                {
                    "chat_id": 4,
                    "question": "Tea?",
                    "options": ["1", "2"],
                },
            ),
            (
                '/poll "Q?" [{"text":"A"},{"text":"B"}]',
                "sendPoll",
                {
                    "chat_id": 4,
                    "question": "Q?",
                    "options": [{"text": "A"}, {"text": "B"}],
                },
            ),
            (
                "/album [photo:https://example.com/a.jpg, video:BAACAg]",
                "sendMediaGroup",
                {
                    "chat_id": 4,
                    "media": [
                        {"type": "photo", "media": "https://example.com/a.jpg"},
                        {"type": "video", "media": "BAACAg"},
                    ],
                },
            ),
        ]
        for source, method, expected in cases:
            with self.subTest(source=source):
                api = RecordingTelegramClient()
                bot = Bot(api)
                register(bot, parse(source, schema=SCHEMA), source_dir=".")
                asyncio.run(bot.handle({
                    "update_id": 32,
                    "message": {"message_id": 10, "chat": {"id": 4}, "text": source.split()[0]},
                }))
                self.assertEqual(api.calls, [(method, expected)])

    def test_event_forms_dispatch_to_telegram_answers(self):
        program = parse('callback_query:approve "Approved" alert\ninline_query []', schema=SCHEMA)
        api = FakeAPI()
        bot = Bot(api)
        register(bot, program, source_dir=".")
        asyncio.run(bot.handle({"update_id": 1, "callback_query": {"id": "cq", "data": "approve", "message": {"chat": {"id": 4}, "message_id": 8}}}))
        asyncio.run(bot.handle({"update_id": 2, "inline_query": {"id": "iq", "query": "find"}}))
        self.assertEqual(api.calls[0], ("answerCallbackQuery", {"callback_query_id": "cq", "text": "Approved", "show_alert": True}))
        self.assertEqual(api.calls[1], ("answerInlineQuery", {"inline_query_id": "iq", "results": []}))

    def test_pin_and_modifiers_work_with_call_only_api(self):
        program = parse('/send "Hello" HTML mute pin', schema=SCHEMA)
        api = FakeAPI()
        bot = Bot(api)
        register(bot, program, source_dir=".")
        asyncio.run(bot.handle({"update_id": 1, "message": {"message_id": 8, "chat": {"id": 4}, "text": "/send"}}))
        self.assertEqual(api.calls[0][0], "sendMessage")
        self.assertEqual(api.calls[0][1]["parse_mode"], "HTML")
        self.assertTrue(api.calls[0][1]["disable_notification"])
        self.assertEqual(api.calls[1][0], "pinChatMessage")

    def test_invalid_shortest_forms_are_rejected(self):
        invalid = ['/photo https://example.com/a.jpg "caption"', '/send "x" text=bad', 'event:inline_query []', '/album [photo:a]', 'callback_query "x" wrong', '/edit "Updated"', '/edit "Updated" 7', '/edit "Updated" @mychannel not-an-id']
        for source in invalid:
            with self.subTest(source=source), self.assertRaises(ShortestSyntaxError):
                parse(source, schema=SCHEMA)

    def test_python_block_requires_explicit_permission(self):
        program = parse('@py bot {\nprint("ok")\n}', schema=SCHEMA)
        bot = Bot(FakeAPI())
        with self.assertRaises(PermissionError):
            register(bot, program, source_dir=".")
        register(bot, program, source_dir=".", allow_blocks={"py:bot"})

    def test_native_helpers_and_schema_validation_limits(self):
        self.assertEqual(len(poll_options("a", "b")), 2)
        with self.assertRaises(ValueError):
            poll_options(*[str(i) for i in range(11)])
        self.assertEqual(len(media_group(("photo", "a"), ("video", "b"))), 2)
        with self.assertRaises(ValueError):
            TelegramClient("token", schema=SCHEMA).call("sendMessage", chat_id=1, text="")

    def test_launcher_modules_are_independently_importable(self):
        self.assertTrue(callable(importlib.import_module("launcher.main").build_bot))
        self.assertTrue(callable(importlib.import_module("launcher.bot").build_bot))

    def test_acl_audit_records_allowed_and_blocked_decisions(self):
        audit = AuditLog(max_entries=2)
        acl = ACL(audit)
        acl.grant("operator", "updates.read")
        self.assertTrue(acl.check("operator", "updates.read"))
        self.assertFalse(acl.check("guest", "updates.read"))
        self.assertEqual([entry.decision for entry in audit.snapshot()], ["allowed", "blocked"])

    def test_bot_acl_gates_telegram_update_admission_and_audits(self):
        audit = AuditLog()
        acl = ACL(audit)
        bot = Bot(FakeAPI(), acl=acl)
        update = {"update_id": 52, "message": {"chat": {"id": 4}, "text": "hello"}}
        self.assertIsNone(asyncio.run(bot._prepare_update(update)))
        self.assertEqual(audit.snapshot()[-1].decision, "blocked")

        acl.grant("telegram", "telegram.receive")
        self.assertEqual(asyncio.run(bot._prepare_update(update),), update)
        self.assertEqual(audit.snapshot()[-1].decision, "allowed")

        class BrokenAudit:
            def record(self, *_args):
                raise OSError("audit storage unavailable")

        fail_closed = Bot(FakeAPI(), acl=ACL(BrokenAudit()))
        self.assertIsNone(asyncio.run(fail_closed._prepare_update(update)))
        self.assertEqual(fail_closed.metrics._values["policy_rejected_total"], 1)

    def test_lease_excludes_other_owner_and_releases(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "lease")
            first = LeaseCoordinator(path, "one", ttl=30)
            second = LeaseCoordinator(path, "two", ttl=30)
            self.assertTrue(first.acquire())
            self.assertFalse(second.acquire())
            first.release()
            self.assertTrue(second.acquire())

    def test_lease_concurrent_acquisition_has_one_owner(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "lease")
            leases = [LeaseCoordinator(path, f"node-{index}", ttl=30) for index in range(8)]
            barrier = threading.Barrier(len(leases))
            results = []

            def acquire(lease):
                barrier.wait()
                results.append(lease.acquire())

            threads = [threading.Thread(target=acquire, args=(lease,)) for lease in leases]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(3)
            self.assertTrue(all(not thread.is_alive() for thread in threads))
            self.assertEqual(sum(results), 1)

    def test_lease_renewal_expiry_and_stale_release_are_fenced(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "lease")
            now = [100.0]
            first = LeaseCoordinator(path, "one", ttl=5, clock=lambda: now[0])
            second = LeaseCoordinator(path, "two", ttl=5, clock=lambda: now[0])
            self.assertTrue(first.acquire())
            now[0] = 104.0
            self.assertTrue(first.renew())
            now[0] = 108.0
            self.assertFalse(second.acquire())
            now[0] = 110.0
            self.assertTrue(second.acquire())
            self.assertFalse(first.renew())
            first.release()
            self.assertTrue(second.renew())
            second.release()
            self.assertFalse(second.renew())

    def test_polling_lease_heartbeat_runs_during_long_poll_and_stops_on_loss(self):
        class CountingLease:
            ttl = 0.09

            def __init__(self, fail=False):
                self.fail = fail
                self.renewals = 0
                self.renewed = threading.Event()

            def acquire(self):
                return True

            def renew(self):
                self.renewals += 1
                self.renewed.set()
                return not self.fail

            def release(self):
                pass

        class LongPollAPI(FakeAPI):
            def __init__(self):
                super().__init__()
                self.poll_entered = threading.Event()

            def deleteWebhook(self, **_kwargs):
                return True

            def getUpdates(self, **_kwargs):
                self.poll_entered.set()
                time.sleep(0.25)
                return []

        async def run():
            healthy_api, healthy_lease = LongPollAPI(), CountingLease()
            healthy_bot = Bot(healthy_api, lease=healthy_lease, polling_timeout=25)
            await healthy_bot.start(mode="polling")
            self.assertTrue(await asyncio.to_thread(healthy_api.poll_entered.wait, 2))
            self.assertTrue(await asyncio.to_thread(healthy_lease.renewed.wait, 2))
            self.assertGreaterEqual(healthy_lease.renewals, 1)
            await healthy_bot.shutdown()

            failing_api, failing_lease = LongPollAPI(), CountingLease(fail=True)
            failing_bot = Bot(failing_api, lease=failing_lease, polling_timeout=25)
            await failing_bot.start(mode="polling")
            await asyncio.wait_for(failing_bot._stop.wait(), timeout=2)
            self.assertEqual(failing_bot.metrics._values["lease_lost_total"], 1)
            await failing_bot.shutdown()

        asyncio.run(run())

    def test_polling_retries_webhook_clear_before_requesting_updates(self):
        async def run():
            calls = []
            holder = {}
            loop = asyncio.get_running_loop()

            class PollAPI:
                def __init__(self):
                    self.clear_attempts = 0

                def deleteWebhook(self, **_kwargs):
                    calls.append("deleteWebhook")
                    self.clear_attempts += 1
                    if self.clear_attempts == 1:
                        raise RuntimeError("temporary Telegram error")
                    return True

                def getUpdates(self, **_kwargs):
                    calls.append("getUpdates")
                    loop.call_soon_threadsafe(holder["bot"].stop)
                    return []

            api = PollAPI()
            bot = Bot(api, retry_base_seconds=0.01)
            holder["bot"] = bot
            await asyncio.wait_for(bot._poll(), timeout=2)
            self.assertEqual(calls, ["deleteWebhook", "deleteWebhook", "getUpdates"])
            self.assertEqual(api.clear_attempts, 2)

        asyncio.run(run())

    def test_polling_shutdown_interrupts_webhook_clear_backoff(self):
        async def run():
            clear_called = threading.Event()
            calls = []

            class UnavailableAPI:
                def deleteWebhook(self, **_kwargs):
                    calls.append("deleteWebhook")
                    clear_called.set()
                    raise RuntimeError("Telegram unavailable")

                def getUpdates(self, **_kwargs):
                    calls.append("getUpdates")
                    raise AssertionError("polling started before webhook removal")

            bot = Bot(UnavailableAPI(), retry_base_seconds=30)
            poll = asyncio.create_task(bot._poll())
            self.assertTrue(await asyncio.to_thread(clear_called.wait, 1))
            bot.stop()
            await asyncio.wait_for(poll, timeout=1)
            self.assertEqual(calls, ["deleteWebhook"])

        asyncio.run(run())

    def test_shared_queue_routes_retries_and_recovers_unacknowledged_work(self):
        with tempfile.TemporaryDirectory() as directory:
            backend = FileSharedQueueBackend(directory)
            members = ["node-a", "node-b"]
            sender = SharedQueueCoordinator("node-a", members, backend)
            item = {
                "update_id": 43,
                "update": {"update_id": 43, "message": {"text": "hello"}},
                "retries": 0,
            }
            owner = sender.owner_for_key("message:43")
            owner_queue = BoundedQueue(1)
            coordinator = SharedQueueCoordinator(owner, members, backend)
            self.assertTrue(sender.enqueue(item))
            self.assertTrue(backend.pending(owner))

            # A full local queue is a transient delivery failure, not data loss.
            self.assertTrue(owner_queue.put({"update_id": -1}))
            self.assertEqual(coordinator.drain_owned(owner_queue), 0)
            self.assertEqual(len(backend.pending(owner)), 1)
            owner_queue.get(0.01)
            self.assertEqual(coordinator.drain_owned(owner_queue), 1)
            self.assertEqual(coordinator.drain_owned(owner_queue), 0)

            # A replacement process replays any record not yet acknowledged.
            replacement = SharedQueueCoordinator(owner, members, backend)
            recovered = BoundedQueue(1)
            self.assertEqual(replacement.drain_owned(recovered), 1)
            self.assertEqual(recovered.get(0.01), item)
            replacement.acknowledge(43)
            self.assertEqual(backend.pending(owner), [])

    def test_bot_runtime_drains_and_acknowledges_shared_inbox(self):
        async def run(directory):
            backend = FileSharedQueueBackend(directory)
            coordinator = SharedQueueCoordinator("single-node", ["single-node"], backend)
            handled = asyncio.Event()
            bot = Bot(FakeAPI(), workers=1, shared_queue=coordinator)

            @bot.text("shared")
            async def on_shared(_ctx):
                handled.set()

            await bot.start(mode="webhook", port=0)
            self.assertTrue(
                bot.admit(
                    {"update_id": 44, "message": {"chat": {"id": 7}, "text": "shared"}}
                )
            )
            await asyncio.wait_for(handled.wait(), timeout=3)
            await bot.shutdown()
            return backend.pending("single-node")

        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(asyncio.run(run(directory)), [])

    def test_dead_letter_replay_moves_admitted_records(self):
        with tempfile.TemporaryDirectory() as directory:
            dlq = DeadLetterQueue(str(Path(directory) / "dead"))
            item = {"update_id": 3, "update": {"update_id": 3}, "retries": 6}
            dlq.append(item)
            queue = BoundedQueue(1)
            self.assertEqual(dlq.replay_into(queue), 1)
            self.assertEqual(queue.get(0.01), item)
            self.assertEqual(dlq.records(), [])

    def test_tls_certificates_reload_without_dropping_active_requests(self):
        from ll_py.server import WebhookServer

        class BlockingMetrics:
            def __init__(self):
                self.entered = threading.Event()
                self.release = threading.Event()

            def render(self):
                self.entered.set()
                if not self.release.wait(10):
                    raise TimeoutError("test did not release the active metrics request")
                return "up 1\n"

        def make_certificate(certfile, keyfile, common_name):
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-keyout",
                    str(keyfile),
                    "-out",
                    str(certfile),
                    "-sha256",
                    "-days",
                    "2",
                    "-subj",
                    f"/CN={common_name}",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

        def peer_certificate(port):
            raw = socket.create_connection(("127.0.0.1", port), timeout=3)
            with ssl._create_unverified_context().wrap_socket(
                raw, server_hostname="localhost"
            ) as connection:
                return connection.getpeercert(binary_form=True)

        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            cert_a, key_a = directory / "a.crt", directory / "a.key"
            cert_b, key_b = directory / "b.crt", directory / "b.key"
            live_cert, live_key = directory / "live.crt", directory / "live.key"
            make_certificate(cert_a, key_a, "initial.local")
            make_certificate(cert_b, key_b, "rotated.local")
            expected_rotated_certificate = ssl.PEM_cert_to_DER_cert(
                cert_b.read_text()
            )
            shutil.copyfile(cert_a, live_cert)
            shutil.copyfile(key_a, live_key)

            metrics = BlockingMetrics()
            bot = type(
                "WebhookTestBot",
                (),
                {
                    "webhook_secret": None,
                    "metrics_path": "/metrics",
                    "metrics": metrics,
                    "_stop": threading.Event(),
                    "_tasks": [],
                },
            )()
            tls = {"certfile": str(live_cert), "keyfile": str(live_key)}
            request_results = []
            request_errors = []
            request_thread = None

            with patch("ll_py.server._TLS_RELOAD_INTERVAL_SECONDS", 0.02):
                server = asyncio.run(
                    WebhookServer(bot, "127.0.0.1", 0, "/hook", tls=tls).start()
                )
                try:
                    port = server.httpd.server_address[1]
                    initial_certificate = peer_certificate(port)

                    def request_active_metrics():
                        try:
                            raw = socket.create_connection(
                                ("127.0.0.1", port), timeout=3
                            )
                            with ssl._create_unverified_context().wrap_socket(
                                raw, server_hostname="localhost"
                            ) as connection:
                                connection.settimeout(5)
                                connection.sendall(
                                    b"GET /metrics HTTP/1.1\r\n"
                                    b"Host: localhost\r\nConnection: close\r\n\r\n"
                                )
                                chunks = []
                                while True:
                                    chunk = connection.recv(4096)
                                    if not chunk:
                                        break
                                    chunks.append(chunk)
                                request_results.append(b"".join(chunks))
                        except Exception as exc:
                            request_errors.append(exc)

                    request_thread = threading.Thread(target=request_active_metrics)
                    request_thread.start()
                    self.assertTrue(metrics.entered.wait(3))

                    # A partial/invalid rotation must not replace the live context.
                    with self.assertLogs("ll_py.server", level="WARNING") as captured:
                        live_key.write_text("invalid private key")
                        self.assertFalse(server.reload_tls())
                    self.assertIn("Keeping existing webhook TLS context", captured.output[0])
                    self.assertEqual(peer_certificate(port), initial_certificate)

                    # The periodic watcher detects the completed rotation without
                    # interrupting the already accepted request above.
                    os.replace(cert_b, live_cert)
                    os.replace(key_b, live_key)
                    deadline = time.monotonic() + 4
                    while time.monotonic() < deadline:
                        if peer_certificate(port) == expected_rotated_certificate:
                            break
                        time.sleep(0.02)
                    self.assertEqual(
                        peer_certificate(port), expected_rotated_certificate
                    )

                    metrics.release.set()
                    request_thread.join(3)
                    self.assertFalse(request_thread.is_alive())
                    self.assertEqual(request_errors, [])
                    self.assertIn(b"200 OK", request_results[0])
                    self.assertIn(b"up 1", request_results[0])
                finally:
                    metrics.release.set()
                    if request_thread is not None:
                        request_thread.join(3)
                    server.shutdown()

    def test_readiness_requires_every_worker_and_the_selected_transport(self):
        from types import SimpleNamespace
        from ll_py.server import WebhookServer

        class Task:
            def __init__(self, finished=False):
                self.finished = finished

            def done(self):
                return self.finished

        stop = threading.Event()
        bot = SimpleNamespace(
            _stop=stop,
            _tasks=[Task(), Task()],
            _runtime_mode="webhook",
            _poll_task=None,
            webhook_secret=None,
            metrics_path="/metrics",
        )
        server = WebhookServer(bot, "127.0.0.1", 0, "/hook")
        alive = threading.Event()
        server.thread = threading.Thread(target=alive.wait, daemon=True)
        server.thread.start()
        try:
            self.assertTrue(server._is_ready())
            bot._tasks[1].finished = True
            self.assertFalse(server._is_ready())
            bot._tasks[1].finished = False
            bot._runtime_mode = "polling"
            self.assertFalse(server._is_ready())
            bot._poll_task = Task()
            self.assertTrue(server._is_ready())
            stop.set()
            self.assertFalse(server._is_ready())
        finally:
            alive.set()
            server.thread.join(1)

    def test_middleware_and_duplicate_admission(self):
        bot = Bot(FakeAPI(), update_middleware=lambda update: update)
        update = {"update_id": 8, "message": {"chat": {"id": 4}, "text": "x"}}
        self.assertTrue(bot.admit(update))
        self.assertTrue(bot.admit(update))
        self.assertEqual(len(bot.queue), 1)

    def test_policy_hooks_run_in_order_and_enforce_bucket_cost(self):
        calls = []

        def transform(update):
            calls.append("transform")
            update["message"]["text"] = "normalized"
            return update

        def before_update(update):
            calls.append("before_update")
            self.assertEqual(update["message"]["text"], "normalized")
            return {"allow": True, "reason": "checked", "tags": ["safe"]}

        def authorize(request):
            calls.append("authorize")
            self.assertEqual(request["principal"], "telegram")
            self.assertEqual(request["capability"], "telegram.receive")
            self.assertEqual(request["update"]["message"]["text"], "normalized")
            return True

        def rate(request):
            calls.append("rate")
            return {"allow": True, "bucket": "chat-4", "cost": 2}

        bot = Bot(
            FakeAPI(),
            transform=transform,
            before_update=before_update,
            authorize=authorize,
            rate=rate,
            update_rate_capacity=3,
            update_rate_refill_per_second=0.01,
        )
        update = {"update_id": 11, "message": {"chat": {"id": 4}, "text": "raw"}}
        prepared = asyncio.run(bot._prepare_update(update))
        self.assertEqual(prepared["message"]["text"], "normalized")
        self.assertEqual(calls, ["transform", "before_update", "authorize", "rate"])
        self.assertEqual(bot.metrics.last_policy_tags, ["safe"])

        calls.clear()
        over_budget = asyncio.run(
            bot._prepare_update(
                {"update_id": 12, "message": {"chat": {"id": 4}, "text": "raw"}}
            )
        )
        self.assertIsNone(over_budget)
        self.assertEqual(calls, ["transform", "before_update", "authorize", "rate"])
        self.assertEqual(bot.metrics._values["policy_rejected_total"], 1)

    def test_policy_deny_and_hook_error_fail_closed_in_order(self):
        calls = []

        def before_update(_update):
            calls.append("before_update")
            return {"allow": False, "reason": "blocked"}

        bot = Bot(
            FakeAPI(),
            transform=lambda update: (calls.append("transform") or update),
            before_update=before_update,
            authorize=lambda _request: (calls.append("authorize") or True),
            rate=lambda _request: (calls.append("rate") or {"cost": 1}),
        )
        update = {"update_id": 13, "message": {"chat": {"id": 4}, "text": "x"}}
        self.assertIsNone(asyncio.run(bot._prepare_update(update)))
        self.assertEqual(calls, ["transform", "before_update"])

        calls.clear()

        def broken_authorize(_request):
            calls.append("authorize")
            raise RuntimeError("policy unavailable")

        bot = Bot(
            FakeAPI(),
            authorize=broken_authorize,
            rate=lambda _request: (calls.append("rate") or {"cost": 1}),
        )
        self.assertIsNone(asyncio.run(bot._prepare_update(update)))
        self.assertEqual(calls, ["authorize"])
        self.assertEqual(bot.metrics._values["policy_errors_total"], 1)
        self.assertEqual(bot.metrics._values["policy_rejected_total"], 1)

        calls.clear()
        bot = Bot(
            FakeAPI(),
            authorize=lambda _request: (calls.append("authorize") or False),
            rate=lambda _request: (calls.append("rate") or {"cost": 1}),
        )
        self.assertIsNone(asyncio.run(bot._prepare_update(update)))
        self.assertEqual(calls, ["authorize"])

        calls.clear()
        bot = Bot(
            FakeAPI(),
            rate=lambda _request: (calls.append("rate") or {"allow": False}),
        )
        self.assertIsNone(asyncio.run(bot._prepare_update(update)))
        self.assertEqual(calls, ["rate"])

    def test_legacy_update_callbacks_keep_order_and_transform_id_is_protected(self):
        calls = []

        def transform(update):
            calls.append("transform")
            update["message"]["text"] = "legacy-normalized"
            return update

        def middleware(update):
            calls.append("middleware")
            return update

        def authorizer(update):
            calls.append("authorizer")
            return update["message"]["text"] == "legacy-normalized"

        bot = Bot(
            FakeAPI(),
            update_transform=transform,
            update_middleware=middleware,
            update_authorizer=authorizer,
        )
        update = {"update_id": 14, "message": {"chat": {"id": 4}, "text": "raw"}}
        prepared = asyncio.run(bot._prepare_update(update))
        self.assertEqual(prepared["message"]["text"], "legacy-normalized")
        self.assertEqual(calls, ["transform", "middleware", "authorizer"])

        changed_id = Bot(FakeAPI(), transform=lambda value: {**value, "update_id": 99})
        self.assertIsNone(asyncio.run(changed_id._prepare_update(update)))

    def test_handler_retry_does_not_recharge_policy_rate_cost(self):
        rate_calls = []
        bot = Bot(
            FakeAPI(),
            rate=lambda request: (
                rate_calls.append(request["update"]["update_id"])
                or {"bucket": "retry", "cost": 1}
            ),
            update_rate_capacity=1,
            update_rate_refill_per_second=0.01,
            max_retries=2,
            retry_base_seconds=0.001,
        )
        handler_calls = []

        async def flaky_handler(_update):
            handler_calls.append(True)
            if len(handler_calls) == 1:
                raise RuntimeError("retry once")
            bot.stop()

        bot.handle = flaky_handler
        update = {"update_id": 15, "message": {"chat": {"id": 4}, "text": "x"}}
        item = {"update_id": 15, "update": update, "retries": 0}
        bot.queue.put(item)
        asyncio.run(bot._worker())
        self.assertEqual(rate_calls, [15])
        self.assertEqual(len(handler_calls), 2)
        self.assertTrue(item["_policy_prepared"])

    def test_bucket_limiter_uses_monotonic_refill_and_isolates_buckets(self):
        limiter = BucketRateLimiter(capacity=2, refill_per_second=1)
        with patch(
            "ll_py.security.time.monotonic",
            side_effect=[10.0, 10.0, 10.5, 11.0, 11.0],
        ):
            self.assertTrue(limiter.consume("one", 2))
            self.assertFalse(limiter.consume("one", 1))
            self.assertTrue(limiter.consume("two", 2))
            self.assertTrue(limiter.consume("one", 1))
            self.assertFalse(limiter.consume("one", 2))

    def test_webhook_start_does_not_acquire_polling_lease(self):
        async def run():
            lease = LeaseProbe()
            bot = Bot(FakeAPI(), lease=lease)
            await bot.start(mode="webhook", port=0)
            await bot.shutdown()
            return lease

        lease = asyncio.run(run())
        self.assertEqual(lease.acquire_calls, 0)
        self.assertEqual(lease.release_calls, 0)

    def test_failed_polling_start_releases_lease(self):
        async def run(directory):
            lease = LeaseProbe()
            bot = Bot(FakeAPI(), lease=lease, spool_path=directory)
            with self.assertRaises(IsADirectoryError):
                await bot.start(mode="polling")
            return lease

        with tempfile.TemporaryDirectory() as directory:
            lease = asyncio.run(run(directory))
        self.assertEqual(lease.acquire_calls, 1)
        self.assertEqual(lease.release_calls, 1)

    def test_shutdown_waits_for_workers_and_releases_polling_lease(self):
        async def run():
            lease = LeaseProbe()
            bot = Bot(FakeAPI(), lease=lease)
            await bot.start(mode="polling")
            await bot.shutdown()
            return lease, bot

        lease, bot = asyncio.run(run())
        self.assertEqual(lease.acquire_calls, 1)
        self.assertEqual(lease.release_calls, 1)
        self.assertEqual(bot._tasks, [])
        self.assertIsNone(bot._poll_task)

    def test_interval_scheduler_starts_once_and_awaits_callback_cleanup(self):
        async def run():
            scheduler = IntervalScheduler()
            scheduler.add(0, lambda: self.fail("invalid task ran"))
            began = asyncio.Event()
            release = asyncio.Event()
            calls = []

            async def callback():
                calls.append(True)
                began.set()
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    await release.wait()
                    raise

            scheduler.add(0.005, callback)
            scheduler.start()
            scheduler.start()
            await asyncio.wait_for(began.wait(), timeout=1)
            stopping = asyncio.create_task(scheduler.stop())
            await asyncio.sleep(0.01)
            self.assertFalse(stopping.done())
            release.set()
            await asyncio.wait_for(stopping, timeout=1)
            self.assertEqual(len(calls), 1)

        asyncio.run(run())

    def test_bot_every_is_lifecycle_managed_and_shutdown_awaits_callbacks(self):
        async def run():
            bot = Bot(object())
            began = asyncio.Event()
            release = asyncio.Event()
            finished = asyncio.Event()

            async def callback():
                began.set()
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    await release.wait()
                    finished.set()
                    raise

            self.assertIs(bot.every(0.005, callback), bot)
            await bot.start(mode="webhook", host="127.0.0.1", port=0)
            await asyncio.wait_for(began.wait(), timeout=1)
            with self.assertRaisesRegex(RuntimeError, "before bot start"):
                bot.every(1, lambda: None)
            stopping = asyncio.create_task(bot.shutdown())
            await asyncio.sleep(0.01)
            self.assertFalse(stopping.done())
            release.set()
            await asyncio.wait_for(stopping, timeout=2)
            self.assertTrue(finished.is_set())

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
