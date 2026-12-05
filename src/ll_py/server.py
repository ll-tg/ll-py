from __future__ import annotations

import hmac
import http.client
import json
import logging
import os
import ssl
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread
from urllib.parse import urlsplit


_TLS_RELOAD_INTERVAL_SECONDS = 1.0
_HTTP_HEADER_MAX_BYTES = 16 * 1024
_HTTP_HEADER_TIMEOUT_SECONDS = 5.0
_HTTP_CONNECTION_TIMEOUT_SECONDS = 15.0
_WEBHOOK_BODY_MAX_BYTES = 4 * 1024 * 1024
_LOG = logging.getLogger(__name__)


def _reject_json_constant(value: str):
    raise ValueError(f"non-standard JSON constant {value} is not allowed")


def _read_webhook_body(handler) -> bytes:
    """Read a bounded fixed-length or chunked HTTP request body."""
    content_length = handler.headers.get("Content-Length")
    transfer_encoding = handler.headers.get("Transfer-Encoding")
    if transfer_encoding:
        if transfer_encoding.strip().lower() != "chunked" or content_length is not None:
            raise ValueError("unsupported or ambiguous body framing")
        chunks = []
        total = 0
        trailer_bytes = 0
        while True:
            line = handler.rfile.readline(1024)
            if not line.endswith(b"\r\n"):
                raise ValueError("invalid chunk size line")
            size_text = line[:-2].split(b";", 1)[0]
            if not size_text or any(
                byte not in b"0123456789abcdefABCDEF" for byte in size_text
            ):
                raise ValueError("invalid chunk size")
            try:
                size = int(size_text, 16)
            except ValueError as exc:
                raise ValueError("invalid chunk size") from exc
            if size < 0:
                raise ValueError("invalid chunk size")
            if size == 0:
                while True:
                    trailer = handler.rfile.readline(8193)
                    trailer_bytes += len(trailer)
                    if not trailer or trailer_bytes > _HTTP_HEADER_MAX_BYTES:
                        raise ValueError("invalid or oversized chunk trailers")
                    if trailer == b"\r\n":
                        return b"".join(chunks)
                    if b":" not in trailer or not trailer.endswith(b"\r\n"):
                        raise ValueError("invalid chunk trailer")
            total += size
            if total > _WEBHOOK_BODY_MAX_BYTES:
                raise OverflowError("payload too large")
            data = handler.rfile.read(size)
            if len(data) != size or handler.rfile.read(2) != b"\r\n":
                raise ValueError("incomplete chunked request body")
            chunks.append(data)

    if content_length is None:
        raise LookupError("content length required")
    try:
        length = int(content_length)
    except ValueError as exc:
        raise ValueError("invalid content length") from exc
    if length < 1:
        raise ValueError("invalid content length")
    if length > _WEBHOOK_BODY_MAX_BYTES:
        raise OverflowError("payload too large")
    body = handler.rfile.read(length)
    if len(body) != length:
        raise ValueError("incomplete request body")
    return body


class _LimitedHeaderReader:
    """Bound aggregate header bytes while leaving the request body untouched."""

    def __init__(self, stream, limit: int):
        self.stream = stream
        self.limit = limit
        self.used = 0

    def readline(self, size: int = -1) -> bytes:
        remaining = self.limit - self.used
        if remaining <= 0:
            raise http.client.HTTPException("request headers exceed 16 KiB")
        read_size = remaining + 1 if size < 0 else min(size, remaining + 1)
        line = self.stream.readline(read_size)
        self.used += len(line)
        if self.used > self.limit:
            raise http.client.HTTPException("request headers exceed 16 KiB")
        return line


class _DeadlineHeaderReader:
    """Enforce one elapsed-time budget across request line and header reads."""

    def __init__(self, stream, connection, deadline: float):
        self.stream = stream
        self.connection = connection
        self.deadline = deadline
        self.finished = False

    def finish(self) -> None:
        self.finished = True
        self.connection.settimeout(_HTTP_CONNECTION_TIMEOUT_SECONDS)

    def readline(self, size: int = -1) -> bytes:
        if self.finished:
            return self.stream.readline(size)
        result = bytearray()
        while size < 0 or len(result) < size:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("HTTP request headers exceeded their absolute deadline")
            self.connection.settimeout(remaining)
            char = self.stream.read(1)
            if not char:
                break
            result.extend(char)
            if char == b"\n":
                break
        return bytes(result)

    def read(self, size: int = -1) -> bytes:
        return self.stream.read(size)


def _secret_matches(provided: str | None, expected: str | None) -> bool:
    """Compare configured webhook secrets without a content-dependent early exit."""
    if expected is None:
        return False
    return provided is not None and hmac.compare_digest(provided, expected)


def _create_tls_context(tls: dict) -> ssl.SSLContext:
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(tls["certfile"], tls["keyfile"])
    if tls.get("cafile"):
        context.load_verify_locations(tls["cafile"])
        if tls.get("require_client_cert"):
            context.verify_mode = ssl.CERT_REQUIRED
    return context


def _tls_file_signature(tls: dict) -> tuple:
    """Return metadata for TLS files, including atomic-renaming replacements."""
    signature = []
    for name in ("certfile", "keyfile", "cafile"):
        path = tls.get(name)
        if not path:
            continue
        try:
            stat = os.stat(path)
            identity = (
                stat.st_dev,
                stat.st_ino,
                stat.st_size,
                stat.st_mtime_ns,
                stat.st_ctime_ns,
            )
        except OSError:
            identity = None
        signature.append((name, os.fspath(path), identity))
    return tuple(signature)


class _WebhookHTTPServer(ThreadingHTTPServer):
    request_queue_size = 128
    daemon_threads = True
    block_on_close = False

    def __init__(self, server_address, handler_class, tls_context=None):
        self.tls_context = tls_context
        super().__init__(server_address, handler_class)

    def get_request(self):
        request, client_address = super().get_request()
        request.settimeout(_HTTP_CONNECTION_TIMEOUT_SECONDS)
        context = self.tls_context
        if context is None:
            return request, client_address
        try:
            request = context.wrap_socket(request, server_side=True)
        except BaseException:
            request.close()
            raise
        return request, client_address


class WebhookServer:
    def __init__(self, bot, host, port, path, secret=None, tls=None):
        self.bot = bot
        self.host = host
        self.port = port
        self.path = path
        self.secret = secret or bot.webhook_secret
        self.tls = tls
        self.httpd = None
        self.thread = None
        self._tls_context = None
        self._tls_signature = None
        self._tls_failed_signature = None
        self._tls_lock = Lock()
        self._tls_reload_stop = Event()
        self._tls_reload_thread = None

    def _is_ready(self) -> bool:
        """Require every worker and the active update transport to be alive."""
        bot = self.bot
        if bot._stop.is_set() or not bot._tasks:
            return False
        if any(task.done() for task in bot._tasks):
            return False
        mode = getattr(bot, "_runtime_mode", "webhook")
        if mode == "polling":
            task = bot._poll_task
            return task is not None and not task.done() and bool(getattr(bot, "_poll_ready", False))
        if mode == "webhook":
            return self.thread is not None and self.thread.is_alive()
        return False

    async def start(self):
        bot, path, secret = self.bot, self.path, self.secret
        metrics_path = bot.metrics_path

        class Handler(BaseHTTPRequestHandler):
            def handle_one_request(self):
                original = self.rfile
                deadline_reader = _DeadlineHeaderReader(
                    original,
                    self.connection,
                    time.monotonic() + _HTTP_HEADER_TIMEOUT_SECONDS,
                )
                self.rfile = deadline_reader
                try:
                    return super().handle_one_request()
                finally:
                    self.rfile = original
                    self.connection.settimeout(_HTTP_CONNECTION_TIMEOUT_SECONDS)

            def parse_request(self):
                original = self.rfile
                self.rfile = _LimitedHeaderReader(original, _HTTP_HEADER_MAX_BYTES)
                try:
                    return super().parse_request()
                finally:
                    self.rfile = original
                    if isinstance(original, _DeadlineHeaderReader):
                        original.finish()

            def do_GET(self):
                request_path = urlsplit(self.path).path
                if request_path == path:
                    bot.metrics.inc("webhook_requests_total")
                    return self._reject(405, b"method not allowed\n")
                if request_path == "/healthz":
                    self._send(200, b"ok\n")
                elif request_path == "/readyz":
                    ready = self._is_ready()
                    self._send(200 if ready else 503, b"ready\n")
                elif request_path == metrics_path:
                    metrics = bot.metrics
                    if hasattr(metrics, "set_gauge"):
                        queue = getattr(bot, "queue", None)
                        if queue is not None:
                            metrics.set_gauge("queue_depth", len(queue))
                            metrics.set_gauge("queue_capacity", queue.capacity)
                            metrics.set_gauge("queue_inflight", getattr(queue, "inflight", 0))
                        spool_path = getattr(getattr(bot, "spool", None), "path", None)
                        try:
                            spool_bytes = os.path.getsize(spool_path) if spool_path else 0
                        except OSError:
                            spool_bytes = 0
                        metrics.set_gauge("spool_bytes", spool_bytes)
                        metrics.set_gauge("queue_durable", int(bool(spool_path)))
                        metrics.set_gauge(
                            "uptime_seconds",
                            max(0.0, time.monotonic() - getattr(bot, "_started_at", time.monotonic())),
                        )
                        metrics.set_gauge(
                            "polling_ready", int(bool(getattr(bot, "_poll_ready", False)))
                        )
                    self._send(
                        200,
                        metrics.render().encode(),
                        "text/plain; version=0.0.4",
                    )
                else:
                    self._send(404, b"not found\n")

            def do_POST(self):
                if urlsplit(self.path).path != path:
                    return self._send(404, b"not found\n")
                bot.metrics.inc("webhook_requests_total")
                if not secret:
                    return self._reject(500, b"webhook secret is not configured\n")
                if not _secret_matches(
                    self.headers.get("X-Telegram-Bot-Api-Secret-Token"), secret
                ):
                    return self._reject(403, b"forbidden\n")
                try:
                    body = _read_webhook_body(self)
                    update = json.loads(body, parse_constant=_reject_json_constant)
                    if not isinstance(update, dict):
                        return self._reject(400, b"update must be a JSON object\n")
                    if not bot.valid_update(update):
                        return self._reject(400, b"invalid update\n")
                    ok, duplicate = bot.admit(update, return_status=True)
                    if ok and not duplicate:
                        bot.metrics.inc("webhook_accepted_total")
                        self._send(202, b"accepted\n")
                    elif duplicate:
                        bot.metrics.inc("webhook_accepted_total")
                        self._send(202, b"accepted\n")
                    else:
                        self._reject(503, b"queue full\n")
                except LookupError:
                    self._reject(411, b"content length required\n")
                except OverflowError:
                    self._reject(413, b"payload too large\n")
                except (ValueError, UnicodeDecodeError, json.JSONDecodeError, OSError):
                    self._reject(400, b"invalid json, body, or content length\n")

            def _reject(self, code, body):
                bot.metrics.inc("webhook_rejected_total")
                self._send(code, body)

            def _method_not_allowed(self):
                if urlsplit(self.path).path == path:
                    bot.metrics.inc("webhook_requests_total")
                    return self._reject(405, b"method not allowed\n")
                self._send(405, b"method not allowed\n")

            def do_PUT(self):
                self._method_not_allowed()

            def do_PATCH(self):
                self._method_not_allowed()

            def do_DELETE(self):
                self._method_not_allowed()

            def do_OPTIONS(self):
                self._method_not_allowed()

            def do_HEAD(self):
                self._method_not_allowed()

            def _send(self, code, body, content_type="text/plain"):
                self.send_response(code)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(body)

            def log_message(self, *_):
                pass

        context = None
        signature = None
        if self.tls:
            # Take a stable snapshot so a concurrent atomic certificate replacement
            # cannot make us record metadata for files that were not actually loaded.
            for _ in range(3):
                before = _tls_file_signature(self.tls)
                context = _create_tls_context(self.tls)
                signature = _tls_file_signature(self.tls)
                if before == signature:
                    break
            else:
                raise RuntimeError("TLS certificate files changed repeatedly during startup")

        httpd = _WebhookHTTPServer(
            (self.host, self.port), Handler, tls_context=context
        )

        self.httpd = httpd
        self._tls_context = context
        self._tls_signature = signature
        self.thread = Thread(target=httpd.serve_forever, daemon=True)
        self.thread.start()
        if self.tls:
            self._tls_reload_stop.clear()
            self._tls_reload_thread = Thread(
                target=self._watch_tls_files,
                name="ll-py-tls-reload",
                daemon=True,
            )
            self._tls_reload_thread.start()
        return self

    def _watch_tls_files(self):
        while not self._tls_reload_stop.wait(_TLS_RELOAD_INTERVAL_SECONDS):
            try:
                self._reload_tls_if_changed()
            except Exception:
                _LOG.exception("Unexpected error while checking webhook TLS files")

    def _reload_tls_if_changed(self, *, force=False) -> bool:
        """Install a fresh TLS context for new handshakes when configured files change."""
        if not self.tls or self.httpd is None:
            return False

        with self._tls_lock:
            signature = _tls_file_signature(self.tls)
            if not force and signature == self._tls_signature:
                return False
            if not force and signature == self._tls_failed_signature:
                return False

            try:
                context = _create_tls_context(self.tls)
            except (OSError, ssl.SSLError, ValueError) as exc:
                # Do not disturb the last working context; a subsequent file change
                # will be retried by the watcher.
                self._tls_failed_signature = signature
                _LOG.warning("Keeping existing webhook TLS context after reload failure: %s", exc)
                return False

            if _tls_file_signature(self.tls) != signature:
                # Files changed while OpenSSL was reading them. Try again on the
                # next poll rather than pairing a context with the wrong snapshot.
                return False

            try:
                # The listener wraps each accepted socket with this context. A
                # reference swap affects future handshakes only; already accepted
                # TLS connections retain their existing SSL objects.
                self.httpd.tls_context = context
            except (OSError, ssl.SSLError, ValueError) as exc:
                self._tls_failed_signature = signature
                _LOG.warning("Keeping existing webhook TLS context after reload failure: %s", exc)
                return False

            self._tls_context = context
            self._tls_signature = signature
            self._tls_failed_signature = None
            return True

    def reload_tls(self) -> bool:
        """Force-load configured TLS files; return False if TLS is disabled or invalid."""
        return self._reload_tls_if_changed(force=True)

    def shutdown(self):
        self._tls_reload_stop.set()
        if self._tls_reload_thread is not None:
            self._tls_reload_thread.join(timeout=5)
            self._tls_reload_thread = None
        self.httpd.shutdown()
        self.thread.join(timeout=5)
        self.httpd.server_close()
